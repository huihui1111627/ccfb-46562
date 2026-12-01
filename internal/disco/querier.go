package disco

import (
	"time"
)

// Querier 是查询方，对一组服务做常驻查询并维护 TTL 缓存（需求 2/3/7）。
//
// 定时器用代号(gen)管理：每次重新安排都让旧代号失效，避免“已触发但仍在
// 调度堆里”的定时器被误判为活跃而反复新建，形成查询风暴。
//
// 提前刷新只允许每条记录在一个寿命周期内触发一次（refreshed 集合），
// 记录被新的应答续期后才解锁，防止“刷新->未到齐->再刷新”的自激循环。
type Querier struct {
	sim     *Sim
	id      string
	seg     string
	queries []ServiceQuery
	cache   *Cache

	pollGen    uint64
	refreshGen uint64
	refreshed  map[string]bool
	interval   time.Duration
	polls      int64
	everMaxed  bool
}

func NewQuerier(sim *Sim, spec QuerierSpec) *Querier {
	return &Querier{
		sim:       sim,
		id:        spec.ID,
		seg:       spec.Seg,
		queries:   spec.QueryS,
		cache:     NewCache(),
		refreshed: map[string]bool{},
	}
}

func (q *Querier) ID() string             { return q.id }
func (q *Querier) MemberOf(s string) bool { return s == q.seg }

func (q *Querier) start() {
	q.interval = PollBase
	q.schedulePoll(200 * time.Millisecond)
}

func (q *Querier) schedulePoll(d time.Duration) {
	gen := q.pollGen + 1
	q.pollGen = gen
	q.sim.sched.After(d, func() {
		if gen != q.pollGen {
			return
		}
		q.poll()
	})
}

func (q *Querier) invalidateRefresh() {
	q.refreshGen++
}

// scheduleRefresh 安排提前刷新点。只有“下一次常规轮询赶不上到期”的记录
// 才需要单独提前查；常规轮询就能续期的记录不产生额外报文。
func (q *Querier) scheduleRefresh(now time.Time) {
	if q.sim.opt.DisableCache || q.cache.len() == 0 {
		return
	}
	var at time.Time
	var key string
	nextPoll := now.Add(q.interval)
	q.cache.Range(func(k string, r Record) bool {
		if q.refreshed[k] {
			return true
		}
		e := q.cache.m[k].expire
		// 常规轮询在到期前会续期 -> 不需要提前刷新。
		if nextPoll.Before(e) {
			return true
		}
		refreshAt := now.Add(time.Duration(float64(e.Sub(now)) * RefreshFrac))
		if at.IsZero() || refreshAt.Before(at) {
			at, key = refreshAt, k
		}
		return true
	})
	if key == "" {
		return
	}
	if !at.After(now) {
		at = now.Add(50 * time.Millisecond)
	}
	gen := q.refreshGen + 1
	q.refreshGen = gen
	q.sim.sched.At(at, func() {
		if gen != q.refreshGen {
			return
		}
		q.onRefresh(key)
	})
}

// poll 发出当前所有常驻查询。带 known-answer 时对端可以只回变化部分。
func (q *Querier) poll() {
	now := q.sim.Now()
	q.polls++
	for _, qq := range q.queries {
		p := newPacket(MsgQuery, q.id, q.seg)
		p.ID = q.sim.nextPktID()
		p.Svc = qq.Svc
		p.Sub = qq.Sub
		if !q.sim.opt.DisableCache {
			q.cache.Range(func(k string, r Record) bool {
				if r.matches(qq.Svc, qq.Sub) {
					p.Known = append(p.Known, r.known())
				}
				return true
			})
		}
		q.sim.send(p)
	}
	if q.sim.opt.DisableCache {
		q.cache = NewCache()
		q.interval = PollBase
	} else {
		// 连续查询同一服务间隔翻倍直到上限；变化发生时由 kick 复位（需求 7）。
		next := time.Duration(float64(q.interval) * PollFactor)
		if next > PollMax {
			next = PollMax
		}
		q.interval = next
		if q.interval >= PollMax {
			q.everMaxed = true
		}
	}
	q.schedulePoll(q.interval)
	// 常规轮询后重新评估刷新点（应答回来后续期会自然解锁）。
	q.invalidateRefresh()
	q.scheduleRefresh(now)
}

// onRefresh 某条记录进入寿命尾部：提前重查一次；同一条记录不再重复触发。
func (q *Querier) onRefresh(key string) {
	if q.sim.opt.DisableCache {
		return
	}
	if _, ok := q.cache.get(key); !ok {
		q.scheduleRefresh(q.sim.Now())
		return
	}
	q.refreshed[key] = true
	q.pollGen++ // 作废尚未触发的常规轮询，由本次 poll 重新排
	q.interval = PollBase
	q.poll()
}

// kick 视图发生变化时调用：立刻恢复高频查询（需求 7）。
func (q *Querier) kick(now time.Time, immediate bool) {
	if q.interval <= PollBase {
		return
	}
	q.pollGen++
	q.interval = PollBase
	delay := PollBase
	if immediate {
		delay = 150 * time.Millisecond
	}
	q.schedulePoll(delay)
}

func (q *Querier) Handle(p *Packet) {
	switch p.Type {
	case MsgAnnounce:
		changed := false
		now := q.sim.Now()
		for _, r := range p.Reps {
			if !q.interested(r) {
				continue
			}
			k := keyOf(r)
			old, ok := q.cache.get(k)
			// 续期（同版本）或新版本都解锁该记录的提前刷新。
			if ok && old.Ver == r.Ver {
				delete(q.refreshed, k)
			} else {
				delete(q.refreshed, k)
				changed = true
			}
			q.cache.put(r, now)
		}
		if changed {
			q.kick(now, false)
		}
		q.invalidateRefresh()
		q.scheduleRefresh(now)
	case MsgBye:
		changed := false
		for _, r := range p.Reps {
			k := keyOf(r)
			if q.interested(r) && q.cache.delete(k) {
				delete(q.refreshed, k)
				changed = true
			}
		}
		if changed {
			q.sim.notify("view", q.id, "视图变化：服务下线，立即重查")
			q.kick(q.sim.Now(), true)
		}
	}
}

func (q *Querier) interested(r Record) bool {
	for _, qq := range q.queries {
		if r.matches(qq.Svc, qq.Sub) {
			return true
		}
	}
	return false
}
