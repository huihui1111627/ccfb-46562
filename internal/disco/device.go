package disco

import (
	"fmt"
	"strings"
)

// link 是设备的一块网卡。
type link struct {
	Seg  string
	Addr string
	Port int
}

type svcRef struct {
	svc, sub string
}

// Device 是一台模拟终端（音箱/灯控台/投影/售货机），实现 Endpoint。
type Device struct {
	sim      *Sim
	id       string
	wantName string
	name     string
	ver      uint64
	online   bool
	links    []link
	services []svcRef

	probeTimer     *Timer
	renewTimer     *Timer
	probeAttempt   int
	probeID        string
	probeObjection bool
	suffix         int // 冲突后自动追加的序号

	conflicts   int // 冲突通知次数（上报上层）
	renames     int
	addrChanges int

	// knownNames 记录各网段上听到的“实例名 -> 设备ID”，用于错过 PROBE
	// 窗口后的冲突兜底（两台设备错峰上线、PROBE 互相没听到的情况）。
	knownNames map[string]map[string]string
}

// NewDevice 按场景规格构建设备，尚未上线。
func NewDevice(sim *Sim, spec DeviceSpec) *Device {
	d := &Device{sim: sim, id: spec.ID, wantName: spec.WantName, name: spec.WantName,
		knownNames: map[string]map[string]string{}}
	for _, l := range spec.Links {
		d.links = append(d.links, link{Seg: l.Seg, Addr: l.Addr, Port: l.Port})
		d.knownNames[l.Seg] = map[string]string{}
	}
	for _, s := range spec.Services {
		d.services = append(d.services, parseSvc(s))
	}
	return d
}

func parseSvc(s string) svcRef {
	svc, sub, _ := strings.Cut(s, ":")
	return svcRef{svc: svc, sub: sub}
}

func (d *Device) ID() string { return d.id }
func (d *Device) MemberOf(seg string) bool {
	for _, l := range d.links {
		if l.Seg == seg {
			return true
		}
	}
	return false
}

// Online 暴露给统计/网页。
func (d *Device) Online() bool { return d.online }

// Boot 是设备上线流程：先在所有接入网段确认实例名可用（需求 1）。
func (d *Device) Boot() {
	if d.online {
		return
	}
	d.ver = 1
	d.name = d.wantName
	d.suffix = 0
	d.probeAttempt = 0
	d.startProbe()
}

// adoptName 采用指定名字直接进入探测上线（名字已保证唯一时使用）。
func (d *Device) adoptName(name string) {
	if d.online {
		return
	}
	d.name = name
	d.probeAttempt = 0
	d.startProbe()
}

func (d *Device) startProbe() {
	d.probeAttempt++
	d.probeObjection = false
	base := newPacket(MsgProbe, d.id, "")
	base.Name = d.name
	d.probeID = d.sim.nextPktID()
	base.ID = d.probeID
	// 多网卡时在每个接入网段各探一次（需求 6 的名字占用也要按网段确认）。
	for _, l := range d.links {
		pp := *base
		pp.Seg = l.Seg
		d.sim.send(&pp)
	}
	d.sim.sched.Cancel(d.probeTimer)
	d.probeTimer = d.sim.sched.After(ProbeTimeout, d.onProbeTimeout)
}

func (d *Device) onProbeTimeout() {
	if d.online {
		return
	}
	if d.probeObjection {
		// 名字冲突：自动换名并重新探测，同时通知上层。
		// 兜底名直接带上设备 ID，保证全局唯一（模拟真实系统的 host 名后缀）。
		d.suffix++
		old := d.name
		d.name = fmt.Sprintf("%s-%s", d.wantName, d.id)
		if d.suffix > 1 {
			d.name = fmt.Sprintf("%s-%s-%d", d.wantName, d.id, d.suffix)
		}
		d.conflicts++
		d.renames++
		d.sim.notify("conflict", d.id,
			fmt.Sprintf("名字 %s 被占用，自动改名 %s 并上报上层", old, d.name))
		d.probeAttempt = 0
		d.startProbe()
		return
	}
	if d.probeAttempt < ProbeAttempts {
		d.startProbe()
		return
	}
	d.online = true
	d.announceAll()
	d.renewTimer = d.sim.sched.After(AnnounceInterval, d.renew)
	d.sim.notify("online", d.id, fmt.Sprintf("以 %s 上线，%d 块网卡", d.name, len(d.links)))
}

func (d *Device) renew() {
	if !d.online {
		return
	}
	d.announceAll()
	d.renewTimer = d.sim.sched.After(AnnounceInterval, d.renew)
}

// recordsFor 生成某块网卡上应通告的记录：地址只取该网段可用的那块（需求 6）。
func (d *Device) recordsFor(l link) []Record {
	var out []Record
	for _, s := range d.services {
		out = append(out, Record{
			Instance: d.name,
			DeviceID: d.id,
			Service:  s.svc,
			Subtype:  s.sub,
			Addr:     l.Addr,
			Port:     l.Port,
			Ver:      d.ver,
			TTLms:    RecordTTL.Milliseconds(),
		})
	}
	return out
}

func (d *Device) announceAll() {
	for _, l := range d.links {
		d.sendRecords(l, d.recordsFor(l), "")
	}
}

func (d *Device) sendRecords(l link, recs []Record, replyTo string) {
	if len(recs) == 0 {
		return
	}
	p := newPacket(MsgAnnounce, d.id, l.Seg)
	p.Reps = recs
	p.ReplyTo = replyTo
	p.ID = d.sim.nextPktID()
	d.sim.send(p)
	if replyTo != "" {
		for _, r := range recs {
			d.sim.markAnswered(l.Seg, replyTo, keyOf(r))
		}
	}
}

// GoOffline 撤销全部网段上的记录（需求 5 的源头撤销）。
func (d *Device) GoOffline() {
	if !d.online {
		return
	}
	d.online = false
	d.sim.sched.Cancel(d.renewTimer)
	d.sim.sched.Cancel(d.probeTimer)
	for _, l := range d.links {
		if recs := d.recordsFor(l); len(recs) > 0 {
			p := newPacket(MsgBye, d.id, l.Seg)
			p.Reps = recs
			p.ID = d.sim.nextPktID()
			d.sim.send(p)
		}
	}
	d.sim.notify("offline", d.id, d.name+" 下线")
}

// changeAddress 换地址后版本号 +1 并立刻重新通告。
func (d *Device) changeAddress() {
	if !d.online {
		return
	}
	d.ver++
	d.addrChanges++
	d.announceAll()
	d.sim.notify("readdr", d.id, d.name+" 更换地址")
}

// manualRename 运维侧改名：先撤旧名，再走探测，冲突同样自动让位。
func (d *Device) manualRename(want string) {
	if !d.online {
		return
	}
	d.GoOffline()
	d.wantName = want
	d.suffix = 0
	d.Boot()
}

// takeUniqueName 撤掉旧名后直接采用带设备 ID 的唯一名再上线。
func (d *Device) takeUniqueName() {
	wasOnline := d.online
	if wasOnline {
		d.GoOffline()
	}
	d.suffix++
	unique := fmt.Sprintf("%s-%s", d.wantName, d.id)
	if d.suffix > 1 {
		unique = fmt.Sprintf("%s-%s-%d", d.wantName, d.id, d.suffix)
	}
	d.name = unique
	d.ver++
	d.adoptName(unique)
}

// toggleService 动态增减一个服务。
func (d *Device) toggleService(spec string) {
	ref := parseSvc(spec)
	for i, s := range d.services {
		if s == ref {
			// 撤销该服务。
			d.ver++
			for _, l := range d.links {
				recs := d.recordsFor(l)
				var gone []Record
				for _, r := range recs {
					if r.Service == ref.svc && r.Subtype == ref.sub {
						gone = append(gone, r)
					}
				}
				if len(gone) > 0 {
					p := newPacket(MsgBye, d.id, l.Seg)
					p.Reps = gone
					p.ID = d.sim.nextPktID()
					d.sim.send(p)
				}
			}
			d.services = append(d.services[:i], d.services[i+1:]...)
			d.sim.notify("service", d.id, "移除服务 "+spec)
			return
		}
	}
	d.services = append(d.services, ref)
	d.ver++
	if d.online {
		d.announceAll()
	}
	d.sim.notify("service", d.id, "新增服务 "+spec)
}

// Handle 处理网段上收到的报文。
func (d *Device) Handle(p *Packet) {
	seg := p.rxSeg
	switch p.Type {
	case MsgProbe:
		// 只有真正在线且名字相同才反对；自己的探测不处理（发送者已被网络层排除）。
		if d.online && p.Name == d.name {
			nak := newPacket(MsgProbeNak, d.id, seg)
			nak.Name = d.name
			nak.ReplyTo = p.ID
			nak.ID = d.sim.nextPktID()
			d.sim.sched.After(d.sim.jitterFor(p.ID), func() { d.sim.send(nak) })
		}
	case MsgProbeNak:
		if !d.online && p.ReplyTo == d.probeID && p.Name == d.name {
			d.probeObjection = true
		}
	case MsgQuery:
		if !d.online {
			return
		}
		var mine []Record
		for _, l := range d.links {
			if l.Seg != seg {
				continue
			}
			for _, r := range d.recordsFor(l) {
				if !r.matches(p.Svc, p.Sub) {
					continue
				}
				// 需求 3：查询方已知道且版本一致的答案，不必再答。
				if knownContains(p.Known, r) {
					continue
				}
				// 需求 4：别人已经答过同样内容就不再答。
				if !d.sim.opt.NoSuppress && d.sim.wasAnswered(seg, p.ID, keyOf(r)) {
					continue
				}
				mine = append(mine, r)
			}
		}
		if len(mine) == 0 {
			return
		}
		replyID := p.ID
		// 抖动应答，触发瞬间再检查：本设备要发的每一条是否都已被别人答过，
		// 只有全部答过才整体放弃；部分已答则只补发剩余部分。
		d.sim.sched.After(d.sim.jitterFor(replyID), func() {
			var l link
			for _, x := range d.links {
				if x.Seg == seg {
					l = x
					break
				}
			}
			var pending []Record
			for _, r := range mine {
				if d.sim.opt.NoSuppress || !d.sim.wasAnswered(seg, replyID, keyOf(r)) {
					pending = append(pending, r)
				}
			}
			if len(pending) == 0 {
				return
			}
			d.sendRecords(l, pending, replyID)
		})
	case MsgAnnounce:
		// 记录本网段上的名字，并做同段重名兜底防御。
		if !p.Fwd {
			for _, r := range p.Reps {
				if d.knownNames[p.rxSeg] != nil {
					d.knownNames[p.rxSeg][r.Instance] = r.DeviceID
				}
			}
		}
		if !d.online || p.Fwd {
			return
		}
		for _, r := range p.Reps {
			if r.Instance == d.name && r.DeviceID != d.id {
				// 同段重名：设备 ID 较小者保留原名，较大者让位（确定性裁决，
				// 避免两台设备互相让位抖动）。
				if d.id > r.DeviceID {
					d.sim.notify("conflict", d.id,
						fmt.Sprintf("与 %s 同段重名（%s），自动让位改名并上报", r.DeviceID, d.name))
					d.conflicts++
					d.renames++
					d.takeUniqueName()
					return
				}
			}
		}
	}
}

func knownContains(known []KnownKey, r Record) bool {
	for _, k := range known {
		if k.Inst == r.Instance && k.Svc == r.Service && k.Sub == r.Subtype && k.Ver == r.Ver {
			return true
		}
	}
	return false
}
