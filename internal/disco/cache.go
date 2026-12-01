package disco

import (
	"sort"
	"time"
)

// cacheEntry 是缓存中的一条记录及其到期时刻。
type cacheEntry struct {
	rec    Record
	expire time.Time
}

// Cache 是保持插入/键序的 TTL 记录缓存，查询方和代理共用。
type Cache struct {
	m map[string]cacheEntry
}

func NewCache() *Cache { return &Cache{m: map[string]cacheEntry{}} }

func (c *Cache) put(r Record, now time.Time) {
	c.m[keyOf(r)] = cacheEntry{rec: r, expire: now.Add(time.Duration(r.TTLms) * time.Millisecond)}
}

// upsertWithTTL 用调用方指定的 TTL 写入（代理会在源 TTL 上加 grace）。
func (c *Cache) upsertWithTTL(r Record, ttl time.Duration, now time.Time) {
	cp := r
	cp.TTLms = ttl.Milliseconds()
	c.m[keyOf(cp)] = cacheEntry{rec: cp, expire: now.Add(ttl)}
}

func (c *Cache) get(key string) (Record, bool) {
	e, ok := c.m[key]
	return e.rec, ok
}

func (c *Cache) delete(key string) bool {
	_, ok := c.m[key]
	delete(c.m, key)
	return ok
}

// expire 删除已到期记录，返回被删除的键。
func (c *Cache) expire(now time.Time) []string {
	var gone []string
	for k, e := range c.m {
		if !e.expire.After(now) {
			gone = append(gone, k)
			delete(c.m, k)
		}
	}
	return gone
}

func (c *Cache) len() int { return len(c.m) }

// Range 按键序遍历，fn 返回 false 提前结束。
func (c *Cache) Range(fn func(k string, r Record) bool) {
	keys := make([]string, 0, len(c.m))
	for k := range c.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !fn(k, c.m[k].rec) {
			return
		}
	}
}

// Entries 返回 (键, 记录, 剩余 TTL) 快照，按键序。
func (c *Cache) Entries(now time.Time) []CacheView {
	var out []CacheView
	c.Range(func(k string, r Record) bool {
		e := c.m[k]
		ttl := e.expire.Sub(now)
		if ttl < 0 {
			ttl = 0
		}
		out = append(out, CacheView{Key: k, Rec: r, TTLms: ttl.Milliseconds(), Expire: e.expire})
		return true
	})
	return out
}

// CacheView 是给网页/测试用的缓存快照项。
type CacheView struct {
	Key    string    `json:"key"`
	Rec    Record    `json:"rec"`
	TTLms  int64     `json:"ttlMs"`
	Expire time.Time `json:"expire"`
}
