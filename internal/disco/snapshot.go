package disco

import "time"

// DeviceLinkView 是网页上的一块网卡视图。
type DeviceLinkView struct {
	Seg  string `json:"seg"`
	Addr string `json:"addr"`
	Port int    `json:"port"`
}

// DeviceView 是设备快照。
type DeviceView struct {
	ID          string           `json:"id"`
	Name        string           `json:"name"`
	WantName    string           `json:"wantName"`
	Online      bool             `json:"online"`
	Ver         uint64           `json:"ver"`
	Links       []DeviceLinkView `json:"links"`
	Services    []string         `json:"services"`
	Conflicts   int              `json:"conflicts"`
	Renames     int              `json:"renames"`
	AddrChanges int              `json:"addrChanges"`
}

// QuerierView 是查询方快照。
type QuerierView struct {
	ID       string      `json:"id"`
	Seg      string      `json:"seg"`
	Queries  []string    `json:"queries"`
	Interval int64       `json:"intervalMs"`
	Polls    int64       `json:"polls"`
	Cache    []CacheView `json:"cache"`
}

// ProxyView 是代理快照。
type ProxyView struct {
	Seg      string      `json:"seg"`
	Cache    []CacheView `json:"cache"`
	FwdCount int64       `json:"fwdCount"`
	ByeCount int64       `json:"byeCount"`
	QueryAns int64       `json:"queryAns"`
}

// SegmentView 是网段快照：成员、报文统计、每秒速率。
type SegmentView struct {
	Name     string           `json:"name"`
	Devices  []string         `json:"devices"`
	Queriers []string         `json:"queriers"`
	Packets  int64            `json:"packets"`
	Bytes    int64            `json:"bytes"`
	ByType   map[string]int64 `json:"byType"`
	PPS      float64          `json:"pps"`
	Wireless bool             `json:"wireless"`
}

// RuleView 是规则快照。
type RuleView struct {
	SrcSeg string `json:"src"`
	DstSeg string `json:"dst"`
	Svc    string `json:"svc"`
	Sub    string `json:"sub"`
}

// Snapshot 是 /api/state 返回的完整模拟状态。
type Snapshot struct {
	Now          string           `json:"now"`
	ElapsedMs    int64            `json:"elapsedMs"`
	Segments     []SegmentView    `json:"segments"`
	Devices      []DeviceView     `json:"devices"`
	Queriers     []QuerierView    `json:"queriers"`
	Proxies      []ProxyView      `json:"proxies"`
	Rules        []RuleView       `json:"rules"`
	Logs         []LogEvent       `json:"logs"`
	TotalPackets int64            `json:"totalPackets"`
	TotalBytes   int64            `json:"totalBytes"`
	ByType       map[string]int64 `json:"byType"`
	Divergence   Divergence       `json:"divergence"`
	Options      Options          `json:"options"`
}

// BuildSnapshot 构建当前完整快照（调用方需持有 Lock）。
func (s *Sim) BuildSnapshot() Snapshot {
	now := s.sched.Now()
	snap := Snapshot{
		Now:          now.Format("15:04:05.000"),
		ElapsedMs:    now.Sub(s.startTime).Milliseconds(),
		ByType:       s.PacketsByType(),
		TotalPackets: s.TotalPackets(),
		TotalBytes:   s.TotalBytes(),
		Logs:         append([]LogEvent{}, s.logs...),
		Options:      s.opt,
		Divergence:   s.div,
	}
	// 网段视图。
	devBySeg := map[string][]string{}
	for _, d := range s.devices {
		for _, l := range d.links {
			devBySeg[l.Seg] = append(devBySeg[l.Seg], d.id)
		}
	}
	qBySeg := map[string][]string{}
	for _, q := range s.queriers {
		qBySeg[q.seg] = append(qBySeg[q.seg], q.id)
	}
	bucketNow := now.Unix()
	for _, seg := range s.sc.Segments {
		st := s.stats[seg]
		// 最近 1 秒的报文数（当前秒桶 + 上一秒剩余比例按整桶展示，网页每秒刷新）。
		pps := float64(st.buckets[bucketNow])
		if pps == 0 {
			pps = float64(st.buckets[bucketNow-1])
		}
		snap.Segments = append(snap.Segments, SegmentView{
			Name:     seg,
			Devices:  append([]string{}, devBySeg[seg]...),
			Queriers: append([]string{}, qBySeg[seg]...),
			Packets:  st.packets,
			Bytes:    st.bytes,
			ByType:   copyTypeMap(st.byType),
			PPS:      pps,
			Wireless: isWireless(seg),
		})
	}
	// 设备视图。
	for _, dspec := range s.sc.Devices {
		d := s.devices[dspec.ID]
		links := []DeviceLinkView{}
		svcs := []string{}
		for _, l := range d.links {
			links = append(links, DeviceLinkView{Seg: l.Seg, Addr: l.Addr, Port: l.Port})
		}
		for _, sv := range d.services {
			if sv.sub != "" {
				svcs = append(svcs, sv.svc+":"+sv.sub)
			} else {
				svcs = append(svcs, sv.svc)
			}
		}
		snap.Devices = append(snap.Devices, DeviceView{
			ID: d.id, Name: d.name, WantName: d.wantName, Online: d.online, Ver: d.ver,
			Links: links, Services: svcs, Conflicts: d.conflicts, Renames: d.renames,
			AddrChanges: d.addrChanges,
		})
	}
	// 查询方视图。
	for _, qspec := range s.sc.Queriers {
		q := s.queriers[qspec.ID]
		qs := []string{}
		for _, qq := range q.queries {
			if qq.Sub != "" {
				qs = append(qs, qq.Svc+":"+qq.Sub)
			} else {
				qs = append(qs, qq.Svc)
			}
		}
		snap.Queriers = append(snap.Queriers, QuerierView{
			ID: q.id, Seg: q.seg, Queries: qs,
			Interval: q.interval.Milliseconds(), Polls: q.polls,
			Cache: q.cache.Entries(now),
		})
	}
	// 代理视图。
	for _, seg := range s.sc.Segments {
		p := s.proxies[seg]
		snap.Proxies = append(snap.Proxies, ProxyView{
			Seg: seg, Cache: p.viewCache.Entries(now),
			FwdCount: p.fwdCount, ByeCount: p.byeCount, QueryAns: p.queryAns,
		})
	}
	// 规则视图。
	for _, r := range s.sc.Rules {
		snap.Rules = append(snap.Rules, RuleView{SrcSeg: r.SrcSeg, DstSeg: r.DstSeg, Svc: r.Svc, Sub: r.Sub})
	}
	return snap
}

func copyTypeMap(m map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// 每隔一个网段标记为无线网段，用来在网页上突出“发现报文占满无线”。
func isWireless(seg string) bool {
	n := 0
	for _, c := range seg {
		if c >= '0' && c <= '9' {
			n = n*10 + int(c-'0')
		}
	}
	return n%2 == 1
}

var _ = time.Second
