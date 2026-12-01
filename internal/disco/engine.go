package disco

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"
)

// Endpoint 是挂在一个或多个网段上的协议实体：设备、查询方、代理。
type Endpoint interface {
	ID() string
	MemberOf(seg string) bool
	Handle(p *Packet)
}

// Options 控制模拟走“全量优化”还是“无缓存无抑制”基线。
type Options struct {
	DisableCache bool // 基线：无 known-answer、无提前刷新、固定 1s 轮询
	NoSuppress   bool // 基线：不做重复应答抑制
}

type segStat struct {
	packets int64
	bytes   int64
	byType  map[string]int64
	buckets map[int64]int64 // 虚拟时间秒 -> 报文数，用于算每秒速率
}

// LogEvent 是网页时间线上展示的一条事件。
type LogEvent struct {
	Time time.Time `json:"time"`
	Kind string    `json:"kind"`
	Dev  string    `json:"dev"`
	Msg  string    `json:"msg"`
}

// Sim 是整个单进程模拟：虚拟网络 + 全部端点 + 统计。
type Sim struct {
	sc    *Scenario
	opt   Options
	sched *Scheduler
	rng   *rand.Rand

	mu        sync.Mutex // 仅保护网页读取与模拟步进之间的并发
	startTime time.Time

	endpoints map[string]Endpoint
	segments  map[string]bool

	devices  map[string]*Device
	queriers map[string]*Querier
	proxies  map[string]*Proxy

	pktSeq uint64

	stats map[string]*segStat

	// 应答抑制：seg -> replyTo -> recKey -> 过期时间
	tracker map[string]map[string]map[string]time.Time

	logs []LogEvent

	// 差异统计（按查询方聚合）
	divState map[string]*divState
	div      Divergence

	eventIdx int
}

type divState struct {
	// open 按“具体差异键（miss/extra/ver:记录键）”记录开始时间，
	// 每条差异独立计时，连续变化不会被并成一个超长段。
	open        map[string]time.Time
	samples     int64
	diffSamples int64
}

// Divergence 是自测与网页展示用的差异统计。
type Divergence struct {
	Samples        int64   `json:"samples"`
	DiffSamples    int64   `json:"diffSamples"`
	DiffRatio      float64 `json:"diffRatio"`
	DiffDurationMs int64   `json:"diffDurationMs"`
	Episodes       int64   `json:"episodes"`
	MaxEpisodeMs   int64   `json:"maxEpisodeMs"`
	AvgEpisodeMs   int64   `json:"avgEpisodeMs"`
}

// NewSim 构建模拟但不启动。
func NewSim(sc *Scenario, opt Options) *Sim {
	s := &Sim{
		sc:        sc,
		opt:       opt,
		sched:     NewScheduler(time.Unix(1_700_000_000, 0)),
		endpoints: map[string]Endpoint{},
		segments:  map[string]bool{},
		devices:   map[string]*Device{},
		queriers:  map[string]*Querier{},
		proxies:   map[string]*Proxy{},
		stats:     map[string]*segStat{},
		tracker:   map[string]map[string]map[string]time.Time{},
		divState:  map[string]*divState{},
	}
	s.rng = rand.New(rand.NewSource(99))
	s.startTime = s.sched.Now()
	for _, seg := range sc.Segments {
		s.segments[seg] = true
		s.stats[seg] = &segStat{byType: map[string]int64{}, buckets: map[int64]int64{}}
	}
	return s
}

func (s *Sim) Opt() Options        { return s.opt }
func (s *Sim) Sched() *Scheduler   { return s.sched }
func (s *Sim) Now() time.Time      { return s.sched.Now() }
func (s *Sim) Scenario() *Scenario { return s.sc }

// Start 实例化所有端点并安排上线、运维事件、差异采样。
func (s *Sim) Start() {
	// 每个网段一个代理。
	for _, seg := range s.sc.Segments {
		px := NewProxy(s, seg)
		s.proxies[seg] = px
		s.register(px)
	}
	// 设备错峰上线。
	for i, dspec := range s.sc.Devices {
		d := NewDevice(s, dspec)
		s.devices[dspec.ID] = d
		s.register(d)
		bootAt := s.startTime.Add(time.Duration(i%40)*120*time.Millisecond +
			time.Duration(s.intn(300))*time.Millisecond)
		s.sched.At(bootAt, d.Boot)
	}
	for _, qspec := range s.sc.Queriers {
		q := NewQuerier(s, qspec)
		s.queriers[qspec.ID] = q
		s.register(q)
		s.divState[qspec.ID] = &divState{open: map[string]time.Time{}}
		s.sched.After(800*time.Millisecond, q.start)
	}
	for _, ev := range s.sc.Events {
		ev := ev
		s.sched.At(ev.At, func() { s.applyEvent(ev) })
	}
	s.sched.After(DivSampleGap, s.sampleDivergence)
	s.sched.Every(500*time.Millisecond, s.cleanupTracker)
}

// Scheduler 周期任务辅助。
func (s *Scheduler) Every(d time.Duration, fn func()) {
	var tick func()
	tick = func() {
		fn()
		s.After(d, tick)
	}
	s.After(d, tick)
}

func (s *Sim) register(e Endpoint) { s.endpoints[e.ID()] = e }

func (s *Sim) intn(n int) int {
	if n <= 0 {
		return 0
	}
	return s.rng.Intn(n)
}

// jitterFor 由报文 ID 确定性派生应答抖动，不消耗全局随机源，
// 这样 map 遍历顺序不会改变随机序列，保证同种子可逐字节复现。
func (s *Sim) jitterFor(pktID string) time.Duration {
	h := uint64(1469598103934665603)
	for i := 0; i < len(pktID); i++ {
		h ^= uint64(pktID[i])
		h *= 1099511628211
	}
	span := uint64(ReplyJitterSpan / time.Millisecond)
	return ReplyJitterMin + time.Duration(h%span)*time.Millisecond
}

// send 在报文所属网段上多播：同段所有端点都会收到，发送者除外。
func (s *Sim) send(p *Packet) {
	b, err := p.encode()
	if err != nil {
		panic(err)
	}
	p.rxSeg = p.Seg
	p.size = len(b)
	st := s.stats[p.Seg]
	st.packets++
	st.bytes += int64(p.size)
	st.byType[p.Type]++
	bucket := s.sched.Now().Unix()
	st.buckets[bucket]++
	// 按端点 ID 排序投递，保证同种子下处理顺序确定、可逐字节复现。
	ids := make([]string, 0, len(s.endpoints))
	for id := range s.endpoints {
		if id != p.From {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		ep := s.endpoints[id]
		if !ep.MemberOf(p.Seg) {
			continue
		}
		ep.Handle(p)
	}
}

// nextPktID 生成确定性报文 ID。
func (s *Sim) nextPktID() string {
	s.pktSeq++
	return fmt.Sprintf("p%d", s.pktSeq)
}

func (s *Sim) markAnswered(seg, replyTo, recKey string) {
	if s.opt.NoSuppress {
		return
	}
	if s.tracker[seg] == nil {
		s.tracker[seg] = map[string]map[string]time.Time{}
	}
	if s.tracker[seg][replyTo] == nil {
		s.tracker[seg][replyTo] = map[string]time.Time{}
	}
	s.tracker[seg][replyTo][recKey] = s.sched.Now().Add(TrackerTTL)
}

func (s *Sim) wasAnswered(seg, replyTo, recKey string) bool {
	m := s.tracker[seg][replyTo]
	if m == nil {
		return false
	}
	exp, ok := m[recKey]
	if !ok {
		return false
	}
	return exp.After(s.sched.Now())
}

func (s *Sim) cleanupTracker() {
	now := s.sched.Now()
	for seg, qs := range s.tracker {
		for qid, keys := range qs {
			for k, exp := range keys {
				if !exp.After(now) {
					delete(keys, k)
				}
			}
			if len(keys) == 0 {
				delete(qs, qid)
			}
		}
		if len(qs) == 0 {
			delete(s.tracker, seg)
		}
	}
}

// Lock/Unlock 供网页服务器在取快照时与模拟步进互斥。
func (s *Sim) Lock()   { s.mu.Lock() }
func (s *Sim) Unlock() { s.mu.Unlock() }

// Step 推进虚拟时间 d。
func (s *Sim) Step(d time.Duration) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sched.RunUntil(s.sched.Now().Add(d))
}

func (s *Sim) notify(kind, dev, msg string) {
	s.logs = append(s.logs, LogEvent{Time: s.sched.Now(), Kind: kind, Dev: dev, Msg: msg})
	if len(s.logs) > 300 {
		s.logs = s.logs[len(s.logs)-300:]
	}
}

func (s *Sim) applyEvent(ev Event) {
	if ev.Kind == "stop" {
		return
	}
	d := s.devices[ev.Dev]
	if d == nil {
		return
	}
	switch ev.Kind {
	case "offline":
		if d.Online() {
			d.GoOffline()
		}
	case "online":
		if !d.Online() {
			d.Boot()
		}
	case "readdr":
		idx := 0
		if ev.Arg == "1" && len(d.links) > 1 {
			idx = 1
		}
		if idx < len(d.links) {
			seg := d.links[idx].Seg
			d.links[idx].Addr = fmt.Sprintf("10.%d.%d.%d",
				segIndex(s.sc, seg), s.intn(250)+1, s.intn(250)+2)
			d.changeAddress()
		}
	case "rename":
		d.manualRename(ev.Arg)
	case "toggle":
		d.toggleService(ev.Arg)
	}
}

func segIndex(sc *Scenario, seg string) int {
	for i, x := range sc.Segments {
		if x == seg {
			return i
		}
	}
	return 0
}

// TotalPackets 全网段报文总数。
func (s *Sim) TotalPackets() int64 {
	var n int64
	for _, st := range s.stats {
		n += st.packets
	}
	return n
}

// TotalBytes 全网段报文字节总数。
func (s *Sim) TotalBytes() int64 {
	var n int64
	for _, st := range s.stats {
		n += st.bytes
	}
	return n
}

// PacketsByType 全网络按类型聚合。
func (s *Sim) PacketsByType() map[string]int64 {
	out := map[string]int64{}
	for _, st := range s.stats {
		for t, n := range st.byType {
			out[t] += n
		}
	}
	return out
}

// groundTruth 计算每个网段“此刻真实可见”的记录集合：
// 本网段设备（本网卡地址）+ 代理规则沿转发路径实际传播进来的远端记录。
// 规则是有向的：seg17 -> seg00 不代表 seg00 -> seg17，真值必须按规则逐条
// 求值，多跳规则通过迭代直到不动点来覆盖。
func (s *Sim) groundTruth() map[string]map[string]Record {
	truth := map[string]map[string]Record{}
	for _, seg := range s.sc.Segments {
		truth[seg] = map[string]Record{}
	}
	for _, d := range s.devices {
		if !d.Online() {
			continue
		}
		for _, lk := range d.links {
			for _, r := range d.recordsFor(lk) {
				truth[lk.Seg][keyOf(r)] = r
			}
		}
	}
	// 迭代应用有向规则直到不动点（多跳传播）。
	for changed := true; changed; {
		changed = false
		for _, rule := range s.sc.Rules {
			dsts := []string{}
			if rule.DstSeg == "*" {
				dsts = append(dsts, s.sc.Segments...)
			} else {
				dsts = append(dsts, rule.DstSeg)
			}
			src := truth[rule.SrcSeg]
			keys := make([]string, 0, len(src))
			for k := range src {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				r := src[k]
				if !r.matches(rule.Svc, rule.Sub) {
					continue
				}
				for _, dst := range dsts {
					if dst == rule.SrcSeg {
						continue
					}
					if _, ok := truth[dst][k]; !ok {
						truth[dst][k] = r
						changed = true
					}
				}
			}
		}
	}
	return truth
}

// sampleDivergence 周期性比对每个查询方视图与真实情况，按差异键独立计时。
func (s *Sim) sampleDivergence() {
	truth := s.groundTruth()
	now := s.sched.Now()
	for id, q := range s.queriers {
		st := s.divState[id]
		st.samples++
		want := map[string]Record{}
		for _, r := range truth[q.seg] {
			for _, qq := range q.queries {
				if r.matches(qq.Svc, qq.Sub) {
					want[keyOf(r)] = r
				}
			}
		}
		have := map[string]Record{}
		q.cache.Range(func(k string, r Record) bool {
			for _, qq := range q.queries {
				if r.matches(qq.Svc, qq.Sub) {
					have[k] = r
				}
			}
			return true
		})
		current := map[string]bool{}
		for k, r := range want {
			h, ok := have[k]
			if !ok {
				current["miss:"+k] = true
			} else if h.Ver != r.Ver {
				current[fmt.Sprintf("ver:%s", k)] = true
			}
		}
		for k := range have {
			if _, ok := want[k]; !ok {
				current["extra:"+k] = true
			}
		}
		if len(current) > 0 {
			st.diffSamples++
		}
		// 新出现的差异开始计时。
		for f := range current {
			if _, ok := st.open[f]; !ok {
				st.open[f] = now
			}
		}
		// 已消失的差异结算为一个完整 episode。
		for f, start := range st.open {
			if !current[f] {
				dur := now.Sub(start).Milliseconds()
				s.div.DiffDurationMs += dur
				s.div.Episodes++
				if dur > s.div.MaxEpisodeMs {
					s.div.MaxEpisodeMs = dur
				}
				delete(st.open, f)
			}
		}
	}
	s.div.Samples = 0
	s.div.DiffSamples = 0
	for _, st := range s.divState {
		s.div.Samples += st.samples
		s.div.DiffSamples += st.diffSamples
	}
	if s.div.Samples > 0 {
		s.div.DiffRatio = float64(s.div.DiffSamples) / float64(s.div.Samples)
	}
	if s.div.Episodes > 0 {
		s.div.AvgEpisodeMs = s.div.DiffDurationMs / s.div.Episodes
	}
	s.sched.After(DivSampleGap, s.sampleDivergence)
}

// DivergenceReport 收尾时调用：把尚未结束的差异段计入并算平均时长。
func (s *Sim) DivergenceReport() Divergence {
	out := s.div
	for _, st := range s.divState {
		for _, start := range st.open {
			dur := s.sched.Now().Sub(start).Milliseconds()
			out.DiffDurationMs += dur
			out.Episodes++
			if dur > out.MaxEpisodeMs {
				out.MaxEpisodeMs = dur
			}
		}
	}
	if out.Episodes > 0 {
		out.AvgEpisodeMs = out.DiffDurationMs / out.Episodes
	}
	if out.Samples > 0 {
		out.DiffRatio = float64(out.DiffSamples) / float64(out.Samples)
	}
	return out
}
