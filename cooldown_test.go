package main

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCooldownBackoffHasFixedStartAndCap(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	var c cooldown
	c.pause(start, cooldownWindow{OpenedAt: start, MinUntil: start.Add(30 * time.Second)})
	now := start
	for n := 1; n <= 12800; n++ {
		before := c.deadline()
		now = before.Add(-time.Millisecond)
		next, rejected, extended := c.reject(now, 30*time.Second)
		want := time.Duration(0)
		switch n {
		case 100:
			want = time.Minute
		case 200:
			want = 2 * time.Minute
		case 400:
			want = 4 * time.Minute
		case 800:
			want = 8 * time.Minute
		case 1600:
			want = 16 * time.Minute
		case 3200:
			want = 32 * time.Minute
		case 6400:
			want = time.Hour
		}
		deadline := before
		if want != 0 {
			deadline = start.Add(want)
		}
		if !next.deadline().Equal(deadline) || rejected != uint64(n) || extended != (want != 0) {
			t.Fatalf("after %d rejected requests: count %d, deadline %v (extended %v), want deadline %v", n, rejected, next.deadline(), extended, deadline)
		}
	}

	now = start.Add(time.Hour)
	if next, rejected, _ := c.reject(now, 30*time.Second); !next.deadline().IsZero() || rejected != 0 {
		t.Fatalf("expired cooldown rejected request until %v", next.deadline())
	}
	c.pause(now, cooldownWindow{OpenedAt: now, MinUntil: now.Add(30 * time.Second)})
	if next, rejected, extended := c.reject(now, 30*time.Second); extended || rejected != 1 || !next.deadline().Equal(now.Add(30*time.Second)) {
		t.Fatal("new cooldown inherited rejected requests")
	}
}

func TestCooldownBackoffPreservesLongRetryAfter(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	long := start.Add(2 * time.Hour)
	var c cooldown
	c.pause(start, cooldownWindow{OpenedAt: start, MinUntil: long})
	for n := 0; n < 6400; n++ {
		next, _, extended := c.reject(start.Add(time.Hour), 30*time.Second)
		if extended || !next.deadline().Equal(long) {
			t.Fatalf("rejected request %d changed upstream deadline to %v", n+1, next.deadline())
		}
	}
}

func TestCooldownBackoffCountsConcurrentRejections(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	var c cooldown
	c.pause(start, cooldownWindow{OpenedAt: start, MinUntil: start.Add(30 * time.Second)})
	var wg sync.WaitGroup
	var extensions atomic.Int32
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, extended := c.reject(start.Add(time.Second), 30*time.Second); extended {
				extensions.Add(1)
			}
		}()
	}
	wg.Wait()
	if deadline := c.deadline(); extensions.Load() != 2 || !deadline.Equal(start.Add(2*time.Minute)) {
		t.Fatalf("got %d extensions, deadline %v; want two extensions to two minutes", extensions.Load(), deadline)
	}
}
