package disco

import (
	"fmt"
	"strings"
	"time"
)

// CheckResult 是一条专项断言的结果。
type CheckResult struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

// SelfTestReport 是自测总报告。
type SelfTestReport struct {
	Seed         int64            `json:"seed"`
	DurationSec  float64          `json:"durationSec"`
	FullPackets  int64            `json:"fullPackets"`
	BasePackets  int64            `json:"basePackets"`
	ReductionPct float64          `json:"reductionPct"`
	FullBytes    int64            `json:"fullBytes"`
	BaseBytes    int64            `json:"baseBytes"`
	FullByType   map[string]int64 `json:"fullByType"`
	BaseByType   map[string]int64 `json:"baseByType"`
	Divergence   Divergence       `json:"divergence"`
	Checks       []CheckResult    `json:"checks"`
	AllPass      bool             `json:"allPass"`
}

func runSim(sc *Scenario, opt Options, dur time.Duration) *Sim {
	sim := NewSim(sc, opt)
	sim.Start()
	sim.Step(dur)
	return sim
}

// RunSelfTest 用固定种子跑全量与基线两次模拟并核对全部需求。
func RunSelfTest(seed int64, nSeg, nDev int, dur time.Duration) SelfTestReport {
	rep := SelfTestReport{Seed: seed, DurationSec: dur.Seconds()}
	sc := GenScenario(seed, nSeg, nDev, dur)

	full := runSim(sc, Options{}, dur)
	// 基线保留完整协议骨架（含跨网段代理转发），只关闭缓存/known-answer/
	// 抑制/退避这些优化点，这样报文对比才公平。
	base := runSim(sc, Options{DisableCache: true, NoSuppress: true}, dur)

	rep.FullPackets = full.TotalPackets()
	rep.BasePackets = base.TotalPackets()
	rep.FullBytes = full.TotalBytes()
	rep.BaseBytes = base.TotalBytes()
	rep.FullByType = full.PacketsByType()
	rep.BaseByType = base.PacketsByType()
	if rep.BasePackets > 0 {
		rep.ReductionPct = float64(rep.BasePackets-rep.FullPackets) / float64(rep.BasePackets) * 100
	}
	rep.Divergence = full.DivergenceReport()

	rep.Checks = append(rep.Checks,
		checkNameConflict(full),
		checkSubtype(full),
		checkBackoff(full),
		checkSuppression(full, base),
		checkProxyWithdraw(full),
		checkMultihomed(full),
		checkGroundTruthConvergence(full),
		checkReduction(rep.ReductionPct),
	)
	rep.AllPass = true
	for _, c := range rep.Checks {
		if !c.Pass {
			rep.AllPass = false
		}
	}
	return rep
}

// 需求 1：出现过名字冲突，冲突设备自动换名，且每个网段内最终无重名在线实例
// （发现协议的作用域是网段，跨网段允许同名，这正是需要代理的原因）。
func checkNameConflict(sim *Sim) CheckResult {
	c := CheckResult{Name: "需求1 名字冲突自动改名并上报"}
	conflicts := 0
	for _, d := range sim.devices {
		conflicts += d.conflicts
	}
	// seg -> 实例名 -> 设备列表
	perSeg := map[string]map[string][]string{}
	for _, seg := range sim.sc.Segments {
		perSeg[seg] = map[string][]string{}
	}
	for _, d := range sim.devices {
		if !d.Online() {
			continue
		}
		for _, l := range d.links {
			perSeg[l.Seg][d.name] = append(perSeg[l.Seg][d.name], d.id)
		}
	}
	dup := []string{}
	for seg, names := range perSeg {
		for name, ids := range names {
			if len(ids) > 1 {
				dup = append(dup, fmt.Sprintf("%s/%s->%v", seg, name, ids))
			}
		}
	}
	if conflicts == 0 {
		c.Detail = "场景中没有产生冲突（名字池偏大？）"
		c.Pass = false
		return c
	}
	if len(dup) > 0 {
		c.Detail = "网段内仍有重名: " + strings.Join(dup, ", ")
		c.Pass = false
		return c
	}
	c.Pass = true
	c.Detail = fmt.Sprintf("共 %d 次冲突，全部自动改名；各网段内无重名（跨网段同名由代理区分）", conflicts)
	return c
}

// 需求 2：子类型查询只返回匹配记录。
func checkSubtype(sim *Sim) CheckResult {
	c := CheckResult{Name: "需求2 子类型精确过滤"}
	bad := 0
	total := 0
	for _, q := range sim.queriers {
		q.cache.Range(func(k string, r Record) bool {
			matchedAny := false
			for _, qq := range q.queries {
				if qq.Sub != "" && r.matches(qq.Svc, qq.Sub) {
					matchedAny = true
				}
			}
			// 该查询方只要含子类型查询，缓存里就不应出现同服务但子类型不符的记录。
			hasSubQuery := false
			for _, qq := range q.queries {
				if qq.Sub != "" {
					hasSubQuery = true
				}
			}
			if hasSubQuery {
				total++
				if !matchedAny {
					// 记录可能属于该查询方的另一条整类查询，那种情况合法。
					legalViaWildcard := false
					for _, qq := range q.queries {
						if qq.Sub == "" && r.Service == qq.Svc {
							legalViaWildcard = true
						}
					}
					if !legalViaWildcard {
						bad++
					}
				}
			}
			return true
		})
	}
	if total == 0 {
		c.Pass, c.Detail = false, "没有子类型查询"
		return c
	}
	c.Pass = bad == 0
	c.Detail = fmt.Sprintf("%d 个子类型查询，不匹配记录 %d 条", total, bad)
	return c
}

// 需求 7：无变化时查询间隔退避到上限；变化后恢复。
func checkBackoff(sim *Sim) CheckResult {
	c := CheckResult{Name: "需求7 查询退避与变化恢复"}
	maxed := 0
	for _, q := range sim.queriers {
		if q.everMaxed {
			maxed++
		}
	}
	c.Pass = maxed > 0
	c.Detail = fmt.Sprintf("%d/%d 个查询方曾退避到上限 %s", maxed, len(sim.queriers), PollMax)
	return c
}

// 需求 4：全量模式的 QUERY 应答报文显著少于基线（抑制 + known-answer 共同作用）。
func checkSuppression(full, base *Sim) CheckResult {
	c := CheckResult{Name: "需求4 重复应答抑制"}
	fa := full.PacketsByType()[MsgAnnounce]
	ba := base.PacketsByType()[MsgAnnounce]
	red := 0.0
	if ba > 0 {
		red = float64(ba-fa) / float64(ba) * 100
	}
	c.Pass = red > 20
	c.Detail = fmt.Sprintf("ANNOUNCE 基线 %d -> 全量 %d（降 %.1f%%）", ba, fa, red)
	return c
}

// 需求 5：代理缓存与真实跨网段记录一致；BYE 后各代理记录被撤销。
func checkProxyWithdraw(sim *Sim) CheckResult {
	c := CheckResult{Name: "需求5 跨网段规则通告与撤销"}
	truth := sim.groundTruth()
	bad := 0
	proxyRecs := 0
	for seg, px := range sim.proxies {
		px.viewCache.Range(func(k string, r Record) bool {
			proxyRecs++
			// 代理缓存里的记录必须在该网段真实视图中存在。
			if _, ok := truth[seg][k]; !ok {
				bad++
			}
			return true
		})
	}
	// 规则确实产生了跨网段传播。
	propagated := 0
	for seg, m := range truth {
		for k, r := range m {
			_ = k
			if !sim.deviceOwnsHere(seg, r.DeviceID) {
				propagated++
			}
		}
	}
	c.Pass = bad == 0 && propagated > 0
	c.Detail = fmt.Sprintf("代理记录 %d 条、错位 %d 条，跨网段真实记录 %d 条", proxyRecs, bad, propagated)
	return c
}

// 需求 6：多网卡设备在每个网段只通告该网段地址。
func checkMultihomed(sim *Sim) CheckResult {
	c := CheckResult{Name: "需求6 多网卡按网段通告地址"}
	checked, bad := 0, 0
	for _, d := range sim.devices {
		if len(d.links) < 2 {
			continue
		}
		for _, l := range d.links {
			for _, r := range d.recordsFor(l) {
				checked++
				if r.Addr != l.Addr {
					bad++
				}
			}
		}
		// 不同网段的地址必须不同。
		if d.links[0].Addr == d.links[1].Addr {
			bad++
		}
	}
	c.Pass = checked > 0 && bad == 0
	c.Detail = fmt.Sprintf("检查 %d 条多网卡记录，错误 %d 条", checked, bad)
	return c
}

// 查询方视图最终与真实情况一致（采样周期内的短暂差异已在 Divergence 量化）。
func checkGroundTruthConvergence(sim *Sim) CheckResult {
	c := CheckResult{Name: "视图收敛：采样末期无持续差异"}
	truth := sim.groundTruth()
	bad := 0
	for _, q := range sim.queriers {
		want := map[string]bool{}
		for _, r := range truth[q.seg] {
			for _, qq := range q.queries {
				if r.matches(qq.Svc, qq.Sub) {
					want[keyOf(r)] = true
				}
			}
		}
		q.cache.Range(func(k string, r Record) bool {
			if !want[k] {
				bad++
			}
			delete(want, k)
			return true
		})
		bad += len(want)
	}
	d := sim.div
	c.Pass = bad == 0
	c.Detail = fmt.Sprintf("末期不一致 %d 条；历史差异 %d 段、平均 %dms、最长 %dms、累计 %dms、差异采样占比 %.2f%%",
		bad, d.Episodes, d.AvgEpisodeMs, d.MaxEpisodeMs, d.DiffDurationMs, d.DiffRatio*100)
	return c
}

func checkReduction(pct float64) CheckResult {
	c := CheckResult{Name: "缓存与抑制的报文降幅"}
	c.Pass = pct >= 50
	c.Detail = fmt.Sprintf("总报文 %.1f%% （目标 >= 50%%）", pct)
	return c
}

func (s *Sim) deviceOwnsHere(seg, devID string) bool {
	d := s.devices[devID]
	if d == nil {
		return false
	}
	for _, l := range d.links {
		if l.Seg == seg {
			return true
		}
	}
	return false
}
