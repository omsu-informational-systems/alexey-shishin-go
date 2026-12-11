package clock

import (
	"context"
	"sort"
	"sync"
	"time"
)

type fakeTimer struct {
	id     uint64
	at     time.Time
	seq    uint64
	onFire func()
}

type Fake struct {
	mu     sync.Mutex
	cond   *sync.Cond
	now    time.Time
	seq    uint64
	nextID uint64
	timers map[uint64]*fakeTimer
}

func NewFake(start time.Time) *Fake {
	f := &Fake{now: start, timers: make(map[uint64]*fakeTimer)}
	f.cond = sync.NewCond(&f.mu)

	return f
}

func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.now
}

func (f *Fake) addTimer(d time.Duration, onFire func()) (uint64, time.Time) {
	f.mu.Lock()
	at := f.now.Add(d)
	f.mu.Unlock()

	return f.addTimerAt(at, onFire)
}

func (f *Fake) addTimerAt(at time.Time, onFire func()) (uint64, time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.seq++
	f.nextID++
	id := f.nextID
	f.timers[id] = &fakeTimer{id: id, at: at, seq: f.seq, onFire: onFire}
	f.cond.Broadcast()

	return id, at
}

func (f *Fake) removeTimer(id uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.timers, id)
	f.cond.Broadcast()
}

func (f *Fake) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)

	f.addTimer(d, func() {
		ch <- f.Now()
	})

	return ch
}

type fakeDeadlineCtx struct {
	parent   context.Context
	deadline time.Time
	done     chan struct{}
	once     sync.Once

	mu  sync.Mutex
	err error
}

func (c *fakeDeadlineCtx) Deadline() (time.Time, bool) {
	return c.deadline, true
}

func (c *fakeDeadlineCtx) Done() <-chan struct{} {
	return c.done
}

func (c *fakeDeadlineCtx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.err
}

func (c *fakeDeadlineCtx) Value(key any) any {
	return c.parent.Value(key)
}

func (c *fakeDeadlineCtx) finish(err error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		c.mu.Unlock()
		close(c.done)
	})
}

func (f *Fake) WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return f.WithDeadline(ctx, f.Now().Add(d))
}

func (f *Fake) WithDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	fctx := &fakeDeadlineCtx{parent: ctx, done: make(chan struct{}), deadline: deadline}
	id, _ := f.addTimerAt(deadline, func() {
		fctx.finish(context.DeadlineExceeded)
	})

	stopWatch := make(chan struct{})

	go func() {
		select {
		case <-ctx.Done():
			fctx.finish(ctx.Err())
			f.removeTimer(id)
		case <-fctx.done:
		case <-stopWatch:
		}
	}()

	var cancelOnce sync.Once

	cancel := func() {
		cancelOnce.Do(func() {
			f.removeTimer(id)
			fctx.finish(context.Canceled)
			close(stopWatch)
		})
	}

	return fctx, cancel
}

func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	now := f.now

	var due []*fakeTimer

	for id, t := range f.timers {
		if !t.at.After(now) {
			due = append(due, t)

			delete(f.timers, id)
		}
	}

	sort.Slice(due, func(i, j int) bool {
		if due[i].at.Equal(due[j].at) {
			return due[i].seq < due[j].seq
		}

		return due[i].at.Before(due[j].at)
	})
	f.cond.Broadcast()
	f.mu.Unlock()

	for _, t := range due {
		t.onFire()
	}
}

func (f *Fake) Waiters() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.timers)
}

func (f *Fake) BlockUntil(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	for len(f.timers) < n {
		f.cond.Wait()
	}
}
