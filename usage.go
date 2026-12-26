package main

import (
	"fmt"
	"io"
	"sync"
	"time"
)

const minutesPerDay = 24 * 60

type requestMinute struct {
	minute int64
	count  uint64
}

type repositoryUsage struct {
	mu      sync.Mutex
	total   uint64
	buckets [minutesPerDay]requestMinute
}

func (u *repositoryUsage) add(now time.Time) {
	minute := now.Truncate(time.Minute).Unix() / 60
	slot := (minute%minutesPerDay + minutesPerDay) % minutesPerDay
	u.mu.Lock()
	defer u.mu.Unlock()
	bucket := &u.buckets[slot]
	if bucket.minute != minute {
		*bucket = requestMinute{minute: minute}
	}
	bucket.count++
	u.total++
}

func (u *repositoryUsage) counts(now time.Time) (total, last24h uint64) {
	minute := now.Truncate(time.Minute).Unix() / 60
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, bucket := range u.buckets {
		if bucket.minute > minute-minutesPerDay && bucket.minute <= minute {
			last24h += bucket.count
		}
	}
	return u.total, last24h
}

func (u *repositoryUsage) write(w io.Writer, cache *diskCache) {
	total, last24h := u.counts(time.Now())
	components, unclassified := cache.componentCounts()
	fmt.Fprintf(w, "# TYPE maven_proxy_repository_requests_total counter\nmaven_proxy_repository_requests_total %d\n", total)
	fmt.Fprintf(w, "# TYPE maven_proxy_repository_requests_24h gauge\nmaven_proxy_repository_requests_24h %d\n", last24h)
	fmt.Fprintf(w, "# TYPE maven_proxy_cached_components gauge\nmaven_proxy_cached_components %d\n", components)
	fmt.Fprintf(w, "# TYPE maven_proxy_cached_unclassified_objects gauge\nmaven_proxy_cached_unclassified_objects %d\n", unclassified)
}
