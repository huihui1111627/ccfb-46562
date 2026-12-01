package disco

import (
	"fmt"
	"math/rand"
	"time"
)

// 乐园设备目录：服务名 -> 子类型候选。
var catalog = map[string][]string{
	"speaker":   {"multichannel", "fullrange"},
	"light":     {"dmx", "artnet"},
	"projector": {"mapped", "standard"},
	"kiosk":     {"ticket", "retail"},
}

var catalogOrder = []string{"speaker", "light", "projector", "kiosk"}

// 实例名前缀池，按服务类型分。数量远小于同类型设备数，用来制造名字冲突。
var namePool = map[string][]string{
	"speaker":   {"pa", "audio", "speaker"},
	"light":     {"light", "dmx", "rig"},
	"projector": {"proj", "beamer"},
	"kiosk":     {"kiosk", "pos", "terminal"},
}

// LinkSpec 描述设备的一块网卡接到哪个网段、用什么地址。
type LinkSpec struct {
	Seg  string
	Addr string
	Port int
}

// DeviceSpec 是场景里的一台设备（初始状态）。
type DeviceSpec struct {
	ID       string
	WantName string
	Links    []LinkSpec
	Services []string // 形如 "speaker:multichannel" 或 "kiosk"
}

// QuerierSpec 描述一个查询方及其常驻查询。
type QuerierSpec struct {
	ID     string
	Seg    string
	QueryS []ServiceQuery
}

// ServiceQuery 是查询方关心的服务（子类型可空）。
type ServiceQuery struct {
	Svc string
	Sub string
}

// Rule 是跨网段通告规则：把 SrcSeg 上匹配 Svc/Sub 的记录通告到 DstSeg。
type Rule struct {
	SrcSeg string
	DstSeg string
	Svc    string
	Sub    string // 空表示该服务的任意子类型
}

// Event 是注入到模拟中的一次随机运维事件。
type Event struct {
	At   time.Time
	Kind string
	Dev  string
	Arg  string
}

// Scenario 是一次完整的模拟输入，全部由固定种子确定性生成。
type Scenario struct {
	Segments []string
	Devices  []DeviceSpec
	Queriers []QuerierSpec
	Rules    []Rule
	Events   []Event
}

// GenScenario 用固定种子生成几十个网段、几百台设备和随机运维事件流。
func GenScenario(seed int64, nSeg, nDev int, duration time.Duration) *Scenario {
	rng := rand.New(rand.NewSource(seed))
	sc := &Scenario{}

	for i := 0; i < nSeg; i++ {
		sc.Segments = append(sc.Segments, fmt.Sprintf("seg%02d", i))
	}

	pickSeg := func() string { return sc.Segments[rng.Intn(nSeg)] }
	addrIn := func(seg string) string {
		idx := 0
		for i, s := range sc.Segments {
			if s == seg {
				idx = i
				break
			}
		}
		return fmt.Sprintf("10.%d.%d.%d", idx, rng.Intn(250)+1, rng.Intn(250)+2)
	}

	for i := 0; i < nDev; i++ {
		svc := catalogOrder[rng.Intn(len(catalogOrder))]
		subs := catalog[svc]
		sub := subs[rng.Intn(len(subs))]
		spec := DeviceSpec{
			ID:       fmt.Sprintf("dev%03d", i),
			WantName: namePool[svc][rng.Intn(len(namePool[svc]))],
			Services: []string{svc + ":" + sub},
		}
		// 约 12% 的设备是多网卡：接到两个不同网段，各有各的地址。
		if rng.Float64() < 0.12 {
			s1, s2 := pickSeg(), pickSeg()
			for s2 == s1 {
				s2 = pickSeg()
			}
			spec.Links = []LinkSpec{
				{Seg: s1, Addr: addrIn(s1), Port: 5000 + rng.Intn(4000)},
				{Seg: s2, Addr: addrIn(s2), Port: 5000 + rng.Intn(4000)},
			}
		} else {
			s1 := pickSeg()
			spec.Links = []LinkSpec{{Seg: s1, Addr: addrIn(s1), Port: 5000 + rng.Intn(4000)}}
		}
		// 8% 的设备再带一个第二服务（模拟音箱自带售卖接口之类）。
		if rng.Float64() < 0.08 {
			svc2 := catalogOrder[rng.Intn(len(catalogOrder))]
			sub2 := catalog[svc2][rng.Intn(len(catalog[svc2]))]
			spec.Services = append(spec.Services, svc2+":"+sub2)
		}
		sc.Devices = append(sc.Devices, spec)
	}

	// 跨网段规则：每个网段选一个“枢纽”，枢纽上的两类服务向若干网段转发。
	hub := sc.Segments[0]
	svcA, svcB := catalogOrder[0], catalogOrder[2] // speaker、projector
	sc.Rules = append(sc.Rules, Rule{SrcSeg: hub, DstSeg: "*", Svc: svcA, Sub: ""})
	for i := 1; i < nSeg; i += 2 {
		sc.Rules = append(sc.Rules,
			Rule{SrcSeg: sc.Segments[i], DstSeg: hub, Svc: svcB, Sub: ""},
			Rule{SrcSeg: hub, DstSeg: sc.Segments[i], Svc: svcB, Sub: ""},
		)
	}
	// 多声道音箱单独加一条精确子类型规则。
	if nSeg > 2 {
		sc.Rules = append(sc.Rules, Rule{SrcSeg: sc.Segments[1], DstSeg: sc.Segments[2], Svc: "speaker", Sub: "multichannel"})
	}

	// 查询方：每个网段一个，混合整类查询与子类型查询。
	for i, seg := range sc.Segments {
		var qs []ServiceQuery
		if i%2 == 0 {
			qs = append(qs, ServiceQuery{Svc: "speaker", Sub: ""})
		} else {
			qs = append(qs, ServiceQuery{Svc: "speaker", Sub: "multichannel"})
		}
		qs = append(qs, ServiceQuery{Svc: catalogOrder[(i+1)%len(catalogOrder)], Sub: ""})
		sc.Queriers = append(sc.Queriers, QuerierSpec{
			ID: fmt.Sprintf("q%02d", i), Seg: seg, QueryS: qs,
		})
	}

	// 随机运维事件：下线/上线、换地址、手动改名、服务增减。
	// 节奏控制在 1.5~3 秒一次，给协议留足收敛窗口，也贴近真实运维频率。
	start := time.Unix(1_700_000_000, 0)
	t := start.Add(3 * time.Second)
	end := start.Add(duration)
	for t.Before(end) {
		t = t.Add(time.Duration(1500+rng.Intn(1500)) * time.Millisecond)
		if !t.Before(end) {
			break
		}
		dev := sc.Devices[rng.Intn(len(sc.Devices))].ID
		r := rng.Float64()
		var ev Event
		switch {
		case r < 0.28:
			ev = Event{At: t, Kind: "offline", Dev: dev}
		case r < 0.56:
			ev = Event{At: t, Kind: "online", Dev: dev}
		case r < 0.78:
			link := rng.Intn(2)
			ev = Event{At: t, Kind: "readdr", Dev: dev, Arg: fmt.Sprintf("%d", link)}
		case r < 0.90:
			ev = Event{At: t, Kind: "rename", Dev: dev, Arg: namePool[catalogOrder[rng.Intn(len(catalogOrder))]][0]}
		default:
			svc := catalogOrder[rng.Intn(len(catalogOrder))]
			sub := catalog[svc][rng.Intn(len(catalog[svc]))]
			ev = Event{At: t, Kind: "toggle", Dev: dev, Arg: svc + ":" + sub}
		}
		sc.Events = append(sc.Events, ev)
	}
	sc.Events = append(sc.Events, Event{At: end, Kind: "stop", Dev: ""})
	return sc
}
