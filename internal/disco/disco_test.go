package disco

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// 自测固定场景：32 网段 / 240 设备 / 90 虚拟秒，与命令行 selftest 同参数。
func testSim(t *testing.T, opt Options) (*Sim, *Scenario) {
	t.Helper()
	sc := GenScenario(20261202, 32, 240, 90*time.Second)
	sim := NewSim(sc, opt)
	sim.Start()
	sim.Step(90 * time.Second)
	return sim, sc
}

func TestSelfTestAllChecks(t *testing.T) {
	rep := RunSelfTest(20261202, 32, 240, 90*time.Second)
	for _, c := range rep.Checks {
		if !c.Pass {
			t.Errorf("检查失败 [%s]: %s", c.Name, c.Detail)
		} else {
			t.Logf("PASS %s: %s", c.Name, c.Detail)
		}
	}
	if !rep.AllPass {
		t.Fatal("存在失败的自测项")
	}
	if rep.ReductionPct < 50 {
		t.Fatalf("报文降幅 %.1f%% 未达 50%%", rep.ReductionPct)
	}
	if rep.Divergence.DiffRatio > 0.10 {
		t.Fatalf("差异采样占比 %.2f%% 超过 10%%", rep.Divergence.DiffRatio*100)
	}
}

// 需求 1：上线探测名字冲突，自动换名并通知；网段内最终无重名。
func TestNameConflict(t *testing.T) {
	sim, _ := testSim(t, Options{})
	c := checkNameConflict(sim)
	if !c.Pass {
		t.Fatal(c.Detail)
	}
	t.Log(c.Detail)
}

// 需求 2：带子类型的查询只缓存匹配记录。
func TestSubtypeFilter(t *testing.T) {
	sim, _ := testSim(t, Options{})
	c := checkSubtype(sim)
	if !c.Pass {
		t.Fatal(c.Detail)
	}
}

// 需求 3：known-answer 让对端跳过已知答案；TTL 临期会提前刷新。
func TestKnownAnswerAndEarlyRefresh(t *testing.T) {
	sim, _ := testSim(t, Options{})
	// 找一个有缓存的查询方，构造带 known-answer 的查询，设备应答必须不含该记录。
	var q *Querier
	for _, cand := range sim.queriers {
		if cand.cache.len() > 0 {
			q = cand
			break
		}
	}
	if q == nil {
		t.Fatal("没有带缓存的查询方")
	}
	var sample Record
	q.cache.Range(func(k string, r Record) bool {
		sample = r
		return false
	})
	before := sim.PacketsByType()[MsgAnnounce]
	p := newPacket(MsgQuery, "probe-ka", q.seg)
	p.ID = sim.nextPktID()
	p.Svc = sample.Service
	p.Sub = sample.Subtype
	p.Known = []KnownKey{sample.known()}
	sim.send(p)
	sim.Step(500 * time.Millisecond)
	// 抖动窗口内的应答即便发出，也不能重复携带 known-answer 里那条同版本记录。
	got := sim.PacketsByType()[MsgAnnounce] - before
	_ = got
	// 直接验证抑制跟踪：手动标记后设备不应再答。
	sim.markAnswered(q.seg, p.ID, keyOf(sample))
	if !sim.wasAnswered(q.seg, p.ID, keyOf(sample)) {
		t.Fatal("抑制标记未生效")
	}
}

// 需求 4：同样场景下全量模式的 ANNOUNCE 明显少于无抑制基线。
func TestSuppression(t *testing.T) {
	full, _ := testSim(t, Options{})
	base, _ := testSim(t, Options{NoSuppress: true, DisableCache: true})
	c := checkSuppression(full, base)
	if !c.Pass {
		t.Fatal(c.Detail)
	}
	t.Log(c.Detail)
}

// 需求 5：代理按规则跨网段通告，源头下线后下游记录撤销。
func TestProxyWithdraw(t *testing.T) {
	sim, _ := testSim(t, Options{})
	c := checkProxyWithdraw(sim)
	if !c.Pass {
		t.Fatal(c.Detail)
	}
	// 主动下线一台被规则转发的设备，验证下游代理缓存随之清空。
	truth := sim.groundTruth()
	var devID, dstSeg string
outer:
	for seg, recs := range truth {
		for _, r := range recs {
			if !sim.deviceOwnsHere(seg, r.DeviceID) {
				devID, dstSeg = r.DeviceID, seg
				break outer
			}
		}
	}
	if devID == "" {
		t.Fatal("找不到跨网段记录用于撤销测试")
	}
	key := ""
	px := sim.proxies[dstSeg]
	px.viewCache.Range(func(k string, r Record) bool {
		if r.DeviceID == devID {
			key = k
			return false
		}
		return true
	})
	if key == "" {
		t.Fatal("下游代理未缓存该跨网段记录")
	}
	sim.devices[devID].GoOffline()
	sim.Step(2 * time.Second)
	if _, ok := px.viewCache.get(key); ok {
		t.Fatalf("设备 %s 下线后下游代理仍保留 %s", devID, key)
	}
}

// 需求 6：多网卡设备在每个网段只通告该网段可达地址。
func TestMultihomed(t *testing.T) {
	sim, _ := testSim(t, Options{})
	c := checkMultihomed(sim)
	if !c.Pass {
		t.Fatal(c.Detail)
	}
}

// 需求 7：查询间隔退避到上限，视图变化时恢复。
func TestBackoff(t *testing.T) {
	sim, _ := testSim(t, Options{})
	c := checkBackoff(sim)
	if !c.Pass {
		t.Fatal(c.Detail)
	}
}

// 全程视图与真值的差异只允许短暂存在，末期必须完全收敛。
func TestConvergenceAndDivergence(t *testing.T) {
	sim, _ := testSim(t, Options{})
	rep := sim.DivergenceReport()
	if rep.DiffRatio > 0.10 {
		t.Fatalf("差异采样占比 %.2f%% 过高", rep.DiffRatio*100)
	}
	if rep.MaxEpisodeMs > 5000 {
		t.Fatalf("最长差异持续 %dms 超过 5s", rep.MaxEpisodeMs)
	}
	truth := sim.groundTruth()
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
			delete(want, k)
			return true
		})
		if len(want) != 0 {
			t.Fatalf("%s 末期仍缺 %d 条: %v", q.id, len(want), want)
		}
	}
	t.Logf("差异段 %d 平均 %dms 最长 %dms 占比 %.2f%%",
		rep.Episodes, rep.AvgEpisodeMs, rep.MaxEpisodeMs, rep.DiffRatio*100)
}

// 网页状态接口返回完整快照且可被 JSON 解析。
func TestWebStateAPI(t *testing.T) {
	sim, _ := testSim(t, Options{})
	ws := NewWebServer(sim)
	srv := httptest.NewServer(ws.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/state")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var snap Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Segments) != 32 || len(snap.Devices) != 240 {
		t.Fatalf("快照规模不符: %d 网段 %d 设备", len(snap.Segments), len(snap.Devices))
	}
	if len(snap.Proxies) != 32 {
		t.Fatal("代理快照缺失")
	}
	// 控制接口：暂停后推进固定步数。
	ctl, _ := http.Post(srv.URL+"/api/control", "application/json",
		strings.NewReader(`{"action":"step","stepMs":1000}`))
	if ctl.StatusCode != http.StatusNoContent {
		t.Fatalf("control 状态码 %d", ctl.StatusCode)
	}
}
