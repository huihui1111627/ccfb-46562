package disco

import (
	"sort"
	"time"
)

// Proxy 是一个网段上的跨网段发现代理（需求 5）。
//
// 每个代理维护两类缓存：
//   - srcCache：本网段设备产生、且本代理要按规则转发出去的记录；
//   - viewCache：其他网段代理转发(Fwd)进来的记录，用于回答本网段查询，
//     其中命中本网段转发规则的记录也会被继续通告到规则目标（多跳规则）。
//
// 转发在“单个处理动作”内沿规则走完所有目标网段；代理之间不依赖对方的
// 周期性重推来续期，而是各自按自己缓存的寿命重发，Fwd 标记杜绝回环。
// 源头下线（BYE）或缓存到期时，撤销沿同样的规则路径逐跳传播。
type Proxy struct {
	sim       *Sim
	seg       string
	srcCache  *Cache
	viewCache *Cache

	fwdCount int64
	byeCount int64
	queryAns int64
}

func NewProxy(sim *Sim, seg string) *Proxy {
	p := &Proxy{
		sim:       sim,
		seg:       seg,
		srcCache:  NewCache(),
		viewCache: NewCache(),
	}
	sim.sched.Every(RecordTTL/3, p.sweep)
	sim.sched.Every(ProxyRepush, p.repush)
	return p
}

func (p *Proxy) ID() string             { return "proxy-" + p.seg }
func (p *Proxy) MemberOf(s string) bool { return s == p.seg }

// exportedFor 判断记录是否被本网段的某条规则选中转发。
func (p *Proxy) exportedFor(r Record) bool {
	for _, rule := range p.sim.sc.Rules {
		if rule.SrcSeg == p.seg && r.matches(rule.Svc, rule.Sub) {
			return true
		}
	}
	return false
}

// destinations 返回规则要求的目标网段（* 展开为除源段外的全部网段）。
func destinations(sc *Scenario, rule Rule, srcSeg string) []string {
	if rule.DstSeg != "*" {
		if rule.DstSeg == srcSeg {
			return nil
		}
		return []string{rule.DstSeg}
	}
	var out []string
	for _, seg := range sc.Segments {
		if seg != srcSeg {
			out = append(out, seg)
		}
	}
	return out
}

func (p *Proxy) Handle(pkt *Packet) {
	switch pkt.Type {
	case MsgAnnounce:
		now := p.sim.Now()
		if pkt.Fwd {
			// 上游代理转发进来：落入视图缓存；命中本网段规则则继续向下游转发。
			for _, r := range pkt.Reps {
				p.viewCache.upsertWithTTL(r, RecordTTL+ProxyGrace, now)
				if p.exportedFor(r) {
					k := keyOf(r)
					if old, ok := p.srcCache.get(k); !ok || old.Ver != r.Ver {
						p.srcCache.upsertWithTTL(r, RecordTTL+ProxyGrace, now)
						p.forward(r, false)
					} else {
						p.srcCache.upsertWithTTL(r, RecordTTL+ProxyGrace, now)
					}
				}
			}
			return
		}
		// 本网段设备的通告：命中规则才转发。
		for _, r := range pkt.Reps {
			if !p.exportedFor(r) {
				continue
			}
			k := keyOf(r)
			if old, ok := p.srcCache.get(k); ok && old.Ver == r.Ver {
				// 周期性重通告：只续期，不重复转发。
				p.srcCache.upsertWithTTL(r, RecordTTL+ProxyGrace, now)
				continue
			}
			p.srcCache.upsertWithTTL(r, RecordTTL+ProxyGrace, now)
			p.forward(r, false)
		}
	case MsgBye:
		if pkt.Fwd {
			for _, r := range pkt.Reps {
				if p.viewCache.delete(keyOf(r)) && p.exportedFor(r) {
					p.srcCache.delete(keyOf(r))
					p.forward(r, true)
				}
			}
			return
		}
		for _, r := range pkt.Reps {
			if !p.exportedFor(r) {
				continue
			}
			if p.srcCache.delete(keyOf(r)) {
				p.viewCache.delete(keyOf(r))
				p.forward(r, true)
			}
		}
	case MsgQuery:
		// 代理用视图缓存回答本网段查询，同样遵守 known-answer 与重复抑制。
		var ans []Record
		p.viewCache.Range(func(k string, r Record) bool {
			if !r.matches(pkt.Svc, pkt.Sub) {
				return true
			}
			if knownContains(pkt.Known, r) {
				return true
			}
			if !p.sim.opt.NoSuppress && p.sim.wasAnswered(p.seg, pkt.ID, k) {
				return true
			}
			ans = append(ans, r)
			return true
		})
		if len(ans) == 0 {
			return
		}
		p.queryAns++
		replyID := pkt.ID
		p.sim.sched.After(p.sim.jitterFor(replyID), func() {
			// 触发瞬间再抑制一次：只发还没被别人答过的记录。
			var pending []Record
			for _, r := range ans {
				if p.sim.opt.NoSuppress || !p.sim.wasAnswered(p.seg, replyID, keyOf(r)) {
					pending = append(pending, r)
				}
			}
			if len(pending) == 0 {
				return
			}
			out := newPacket(MsgAnnounce, p.ID(), p.seg)
			out.ID = p.sim.nextPktID()
			out.Fwd = true
			out.ReplyTo = replyID
			out.Reps = pending
			p.sim.send(out)
			for _, r := range pending {
				p.sim.markAnswered(p.seg, replyID, keyOf(r))
			}
		})
	}
}

// forwardBatch 把一组记录按目标网段打包成一个报文发送。真实 mDNS 代理也是
// 把多条 RR 合在同一个多播报文里，逐记录单播会让报文数随记录数线性膨胀。
func (p *Proxy) forwardBatch(recs []Record, bye bool) {
	buckets := map[string][]Record{}
	for _, r := range recs {
		dstSet := map[string]bool{}
		for _, rule := range p.sim.sc.Rules {
			if rule.SrcSeg != p.seg || !r.matches(rule.Svc, rule.Sub) {
				continue
			}
			for _, d := range destinations(p.sim.sc, rule, p.seg) {
				dstSet[d] = true
			}
		}
		for dst := range dstSet {
			buckets[dst] = append(buckets[dst], r)
		}
	}
	// 确定性输出顺序，保证固定种子可复现。
	dsts := make([]string, 0, len(buckets))
	for d := range buckets {
		dsts = append(dsts, d)
	}
	sort.Strings(dsts)
	for _, dst := range dsts {
		recs := buckets[dst]
		sort.Slice(recs, func(i, j int) bool { return keyOf(recs[i]) < keyOf(recs[j]) })
		var out *Packet
		if bye {
			out = newPacket(MsgBye, p.ID(), dst)
		} else {
			out = newPacket(MsgAnnounce, p.ID(), dst)
		}
		out.ID = p.sim.nextPktID()
		out.Fwd = true
		out.Reps = recs
		p.sim.send(out)
		if bye {
			p.byeCount += int64(len(recs))
		} else {
			p.fwdCount += int64(len(recs))
		}
	}
}

func (p *Proxy) forward(r Record, bye bool) {
	p.forwardBatch([]Record{r}, bye)
}

// repush 周期性把本代理缓存中仍有效的记录打包重发给各目标网段，为下游续期。
func (p *Proxy) repush() {
	var recs []Record
	p.srcCache.Range(func(k string, r Record) bool {
		recs = append(recs, r)
		return true
	})
	if len(recs) > 0 {
		p.forwardBatch(recs, false)
	}
}

// sweep 清理到期缓存；源头静默消失（没发 BYE）的记录也要在下游撤销。
func (p *Proxy) sweep() {
	p.expireWithRevoke(p.sim.Now())
}

func (p *Proxy) expireWithRevoke(now time.Time) []Record {
	var revoked []Record
	for k, e := range p.srcCache.m {
		if !e.expire.After(now) {
			revoked = append(revoked, e.rec)
			delete(p.srcCache.m, k)
		}
	}
	for _, r := range revoked {
		p.viewCache.delete(keyOf(r))
		p.forward(r, true)
		p.byeCount++
	}
	p.viewCache.expire(now)
	return revoked
}
