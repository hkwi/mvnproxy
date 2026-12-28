package main

import (
	"math/bits"
	"sync"
	"time"
)

const (
	firstCooldownBackoff = 100
	maxCooldownBackoff   = time.Hour
)

type cooldownWindow struct {
	OpenedAt time.Time     `json:"opened_at"`
	MinUntil time.Time     `json:"min_until"`
	Backoff  time.Duration `json:"backoff,omitempty"`
}

func (w cooldownWindow) deadline() time.Time {
	return maxDeadline(w.MinUntil, w.OpenedAt.Add(w.Backoff))
}

func (w cooldownWindow) merge(now time.Time, other cooldownWindow) cooldownWindow {
	if !other.deadline().After(now) {
		return w
	}
	if !w.deadline().After(now) {
		return other
	}
	if !other.OpenedAt.IsZero() && (w.OpenedAt.IsZero() || other.OpenedAt.Before(w.OpenedAt)) {
		w.OpenedAt = other.OpenedAt
	}
	w.MinUntil = maxDeadline(w.MinUntil, other.MinUntil)
	w.Backoff = max(w.Backoff, other.Backoff)
	return w
}

type cooldown struct {
	mu       sync.Mutex
	window   cooldownWindow
	rejected uint64
}

func (c *cooldown) deadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.window.deadline()
}

func (c *cooldown) pause(now time.Time, window cooldownWindow) (cooldownWindow, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	opened := !c.window.deadline().After(now) && window.deadline().After(now)
	if opened {
		c.rejected = 0
	}
	c.window = c.window.merge(now, window)
	return c.window, opened
}

func (c *cooldown) reject(now time.Time, base time.Duration) (cooldownWindow, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.window.deadline()
	if !previous.After(now) {
		return cooldownWindow{}, 0, false
	}
	if c.rejected != ^uint64(0) {
		c.rejected++
	}
	if c.window.OpenedAt.IsZero() || c.window.Backoff == maxCooldownBackoff {
		return c.window, c.rejected, false
	}
	step := c.rejected / firstCooldownBackoff
	if step == 0 || step&(step-1) != 0 || c.rejected%firstCooldownBackoff != 0 {
		return c.window, c.rejected, false
	}
	backoff := min(base, maxCooldownBackoff)
	for n := bits.Len64(step); n > 0 && backoff < maxCooldownBackoff; n-- {
		backoff = min(backoff*2, maxCooldownBackoff)
	}
	c.window.Backoff = max(c.window.Backoff, backoff)
	return c.window, c.rejected, c.window.deadline().After(previous)
}

type sourceCooldown struct {
	mu     sync.Mutex
	origin string
	until  time.Time
}

func (c *sourceCooldown) block(origin string, until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if until.After(c.until) {
		c.origin, c.until = origin, until
	}
}

func (c *sourceCooldown) blockedBy(now time.Time) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.until.After(now) {
		return c.origin
	}
	return ""
}
