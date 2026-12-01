package disco

import (
	"testing"
	"time"
)

func TestDeterministicReplay(t *testing.T) {
	run := func() int64 {
		sc := GenScenario(777, 20, 120, 40*time.Second)
		sim := NewSim(sc, Options{})
		sim.Start()
		sim.Step(40 * time.Second)
		return sim.TotalPackets()
	}
	a, b := run(), run()
	if a != b {
		t.Fatalf("同种子两次模拟报文数不一致: %d vs %d", a, b)
	}
	t.Logf("同种子两次均为 %d 报文", a)
}

func TestMultipleSeeds(t *testing.T) {
	for _, seed := range []int64{1, 42, 99, 20261202} {
		rep := RunSelfTest(seed, 24, 160, 60*time.Second)
		if !rep.AllPass {
			for _, c := range rep.Checks {
				if !c.Pass {
					t.Errorf("seed=%d 失败 [%s]: %s", seed, c.Name, c.Detail)
				}
			}
		}
		t.Logf("seed=%d 降幅=%.1f%% 差异占比=%.2f%% 段数=%d",
			seed, rep.ReductionPct, rep.Divergence.DiffRatio*100, rep.Divergence.Episodes)
	}
}
