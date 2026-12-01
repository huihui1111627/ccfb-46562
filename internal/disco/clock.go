package disco

import (
	"container/heap"
	"math"
	"time"
)

// Timer 是虚拟时钟上的一次定时回调。
type Timer struct {
	id       uint64
	at       time.Time
	fn       func()
	canceled bool
	index    int
}

// Cancel 取消定时器，已取消或已触发的调用是安全的。
func (t *Timer) Cancel() { t.canceled = true }

// Active 报告定时器是否仍会触发。
func (t *Timer) Active() bool { return t != nil && !t.canceled }

type timerHeap []*Timer

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].at.Equal(h[j].at) {
		return h[i].id < h[j].id
	}
	return h[i].at.Before(h[j].at)
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *timerHeap) Push(x any) {
	t := x.(*Timer)
	t.index = len(*h)
	*h = append(*h, t)
}
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}

// Scheduler 是单线程的虚拟时间调度器，所有回调都在 Sim 的步进中同步执行，
// 因此整个模拟不需要锁（网页快照读取在 sim 自己的互斥外另做保护）。
type Scheduler struct {
	now time.Time
	h   timerHeap
	seq uint64
}

func NewScheduler(start time.Time) *Scheduler {
	return &Scheduler{now: start, h: timerHeap{}}
}

func (s *Scheduler) Now() time.Time { return s.now }

// After 在 d 之后触发 fn。
func (s *Scheduler) After(d time.Duration, fn func()) *Timer {
	return s.At(s.now.Add(d), fn)
}

// At 在绝对时间 t 触发 fn。
func (s *Scheduler) At(t time.Time, fn func()) *Timer {
	s.seq++
	tm := &Timer{id: s.seq, at: t, fn: fn, index: -1}
	heap.Push(&s.h, tm)
	return tm
}

func (s *Scheduler) Cancel(t *Timer) {
	if t != nil {
		t.Cancel()
	}
}

// Next 返回下一个定时器的触发时间，没有则返回远未来。
func (s *Scheduler) Next() time.Time {
	for len(s.h) > 0 && s.h[0].canceled {
		heap.Pop(&s.h)
	}
	if len(s.h) == 0 {
		return s.now.Add(math.MaxInt64 / 4)
	}
	return s.h[0].at
}

// RunUntil 执行所有截止时间不晚于 deadline 的定时器，推进虚拟时钟。
// 返回执行的回调数量。
func (s *Scheduler) RunUntil(deadline time.Time) int {
	n := 0
	for {
		for len(s.h) > 0 && s.h[0].canceled {
			heap.Pop(&s.h)
		}
		if len(s.h) == 0 || s.h[0].at.After(deadline) {
			break
		}
		t := heap.Pop(&s.h).(*Timer)
		if t.canceled {
			continue
		}
		s.now = t.at
		fn := t.fn
		t.fn = nil
		fn()
		n++
	}
	if s.now.Before(deadline) {
		s.now = deadline
	}
	return n
}

// Pending 返回尚未触发且未取消的定时器数量（测试用）。
func (s *Scheduler) Pending() int {
	alive := 0
	for _, t := range s.h {
		if !t.canceled {
			alive++
		}
	}
	return alive
}
