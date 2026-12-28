package main

import (
	"context"
	"sync"
	"time"
)

type resolutionStep struct {
	Event          string `json:"event"`
	Method         string `json:"method,omitempty"`
	Host           string `json:"host,omitempty"`
	Origin         string `json:"origin,omitempty"`
	ToOrigin       string `json:"to_origin,omitempty"`
	BlockedBy      string `json:"blocked_by_origin,omitempty"`
	Role           string `json:"role,omitempty"`
	CacheKind      string `json:"cache_kind,omitempty"`
	Positive       string `json:"positive_cache,omitempty"`
	Negative       string `json:"negative_cache,omitempty"`
	Route          string `json:"route,omitempty"`
	Reason         string `json:"reason,omitempty"`
	Status         int    `json:"status,omitempty"`
	CauseStatus    int    `json:"cause_status,omitempty"`
	Outcome        string `json:"outcome,omitempty"`
	Policy         string `json:"policy,omitempty"`
	CacheControl   string `json:"cached_cache_control,omitempty"`
	CacheAge       *int64 `json:"cache_age_seconds,omitempty"`
	WriteCompleted *bool  `json:"request_write_completed,omitempty"`
	Rejections     uint64 `json:"cooldown_rejections,omitempty"`
}

const maxResolutionLogSteps = 64

type resolutionLog struct {
	mu      sync.Mutex
	steps   []resolutionStep
	omitted int
}

type resolutionLogKey struct{}

func withResolutionLog(ctx context.Context, log *resolutionLog) context.Context {
	return context.WithValue(ctx, resolutionLogKey{}, log)
}

func logResolution(ctx context.Context, step resolutionStep) {
	if log, ok := ctx.Value(resolutionLogKey{}).(*resolutionLog); ok {
		log.mu.Lock()
		defer log.mu.Unlock()
		if len(log.steps) >= maxResolutionLogSteps {
			log.omitted++
			return
		}
		log.steps = append(log.steps, step)
	}
}

func (log *resolutionLog) appendTo(steps []resolutionStep, omitted int) ([]resolutionStep, int) {
	log.mu.Lock()
	defer log.mu.Unlock()
	count := min(maxResolutionLogSteps-len(steps), len(log.steps))
	return append(steps, log.steps[:count]...), omitted + log.omitted + len(log.steps) - count
}

func cacheAgeSeconds(t time.Time) *int64 {
	if t.IsZero() {
		return nil
	}
	seconds := int64(max(0, time.Since(t)) / time.Second)
	return &seconds
}
