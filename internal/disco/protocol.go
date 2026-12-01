package disco

import (
	"encoding/json"
	"time"
)

// PDP(Park Discovery Protocol) 简化版报文。
// 真实系统里这一段会是 mDNS/DNS-SD 风格的多播 DNS，这里用 JSON 承载，
// 字段语义与 mDNS 的 RR / known-answer / suppression 一一对应。
const (
	// MsgProbe 设备上线时探测实例名是否被占用。
	MsgProbe = "PROBE"
	// MsgProbeNak 名字已被占用，要求探测方改名。
	MsgProbeNak = "PROBE_NAK"
	// MsgQuery 查询某类服务，可带子类型，可带 known-answer。
	MsgQuery = "QUERY"
	// MsgAnnounce 通告服务记录，也作为 QUERY 的应答（ReplyTo 指向查询报文）。
	MsgAnnounce = "ANNOUNCE"
	// MsgBye 服务实例下线，缓存方应立即删除。
	MsgBye = "BYE"
)

// 协议时序常量（虚拟时间）。
const (
	ProtoVersion = 1

	RecordTTL        = 6 * time.Second // 服务记录有效期
	AnnounceInterval = RecordTTL / 2   // 定期重通告间隔
	ProbeTimeout     = 400 * time.Millisecond
	ProbeAttempts    = 2 // 连续两轮无人反对才认为名字可用

	ReplyJitterMin  = 20 * time.Millisecond // 应答随机延迟下限
	ReplyJitterSpan = 130 * time.Millisecond

	PollBase     = 1 * time.Second // 查询方首次轮询间隔
	PollMax      = 4 * time.Second // 退避上限：不得超过记录寿命，否则缓存会先过期
	PollFactor   = 2.0
	RefreshFrac  = 0.8 // 记录寿命到 80% 时提前刷新
	ProxyGrace   = 1 * time.Second
	ProxyRepush  = RecordTTL / 2   // 代理向下游重通告的周期，保证转发记录可续期
	TrackerTTL   = 1 * time.Second // 同一 QUERY 的应答抑制跟踪窗口
	DivSampleGap = 100 * time.Millisecond
)

// Record 是一条服务记录。Ver 只在内容变化（改名/换地址/服务增减）时递增，
// 周期性重通告保持同一 Ver，这样 known-answer 才能命中。
type Record struct {
	Instance string `json:"inst"`
	DeviceID string `json:"dev"`
	Service  string `json:"svc"`
	Subtype  string `json:"sub,omitempty"`
	Addr     string `json:"addr"`
	Port     int    `json:"port"`
	Ver      uint64 `json:"ver"`
	TTLms    int64  `json:"ttl"`
}

// KnownKey 是查询方携带的已知答案。
type KnownKey struct {
	Inst string `json:"inst"`
	Svc  string `json:"svc"`
	Sub  string `json:"sub,omitempty"`
	Ver  uint64 `json:"ver"`
}

// Packet 是链路上传输的 PDP 报文。
type Packet struct {
	V       int        `json:"v"`
	Type    string     `json:"t"`
	ID      string     `json:"id"`
	From    string     `json:"from"`
	Seg     string     `json:"seg"` // 报文起源网段
	Fwd     bool       `json:"fwd,omitempty"`
	Name    string     `json:"name,omitempty"`
	Svc     string     `json:"svc,omitempty"`
	Sub     string     `json:"sub,omitempty"`
	ReplyTo string     `json:"reply_to,omitempty"`
	Known   []KnownKey `json:"known,omitempty"`
	Reps    []Record   `json:"reps,omitempty"`

	// 以下字段由网络层填写，不参与序列化。
	rxSeg string
	size  int
}

func newPacket(typ, from, seg string) *Packet {
	return &Packet{V: ProtoVersion, Type: typ, From: from, Seg: seg}
}

func (p *Packet) encode() ([]byte, error) {
	b, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	p.size = len(b)
	return b, nil
}

// RecKey 是记录在单个网段视图内的唯一键（不含 Ver）。
func RecKey(inst, svc, sub string) string {
	return inst + "|" + svc + "|" + sub
}

func keyOf(r Record) string { return RecKey(r.Instance, r.Service, r.Subtype) }

func (r Record) known() KnownKey {
	return KnownKey{Inst: r.Instance, Svc: r.Service, Sub: r.Subtype, Ver: r.Ver}
}

// matches 判断记录是否满足查询：服务名必须相等；子类型为空表示不限，
// 非空时要求精确匹配。
func (r Record) matches(svc, sub string) bool {
	if r.Service != svc {
		return false
	}
	if sub != "" && r.Subtype != sub {
		return false
	}
	return true
}
