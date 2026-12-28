package main

import (
	"errors"
	"fmt"
	"io"
	"sort"
	"syscall"
	"time"
)

const (
	evictionBytes = iota
	evictionEntries
	evictionReasonCount
)

var cacheResidenceBounds = [...]time.Duration{
	10 * time.Second, time.Minute, 5 * time.Minute, 15 * time.Minute,
	time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour,
	24 * time.Hour, 3 * 24 * time.Hour, 7 * 24 * time.Hour,
	14 * 24 * time.Hour, 30 * 24 * time.Hour, 90 * 24 * time.Hour,
}

type cacheEvictions [evictionReasonCount]residenceHistogram

type residenceHistogram struct {
	bins    [len(cacheResidenceBounds) + 1]uint64
	seconds float64
}

func (h *residenceHistogram) observe(age time.Duration) {
	age = max(age, 0)
	i := sort.Search(len(cacheResidenceBounds), func(i int) bool { return age <= cacheResidenceBounds[i] })
	h.bins[i]++
	h.seconds += age.Seconds()
}

type cacheTelemetry struct {
	bytes, maxBytes     int64
	oldest, leastRecent time.Time
	evictions           cacheEvictions
	diskFull            uint64
}

func (d *diskCache) observeWriteError(err error) {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		d.diskFull.Add(1)
	}
}

func (d *diskCache) telemetry() (s cacheTelemetry) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s.bytes, s.maxBytes, s.evictions, s.diskFull = d.bytes, d.maxBytes, d.evictions, d.diskFull.Load()
	for _, e := range d.items {
		item := e.Value.(*cacheItem)
		if item.storedAt.IsZero() {
			continue
		}
		if s.oldest.IsZero() || item.storedAt.Before(s.oldest) {
			s.oldest = item.storedAt
		}
		if s.leastRecent.IsZero() || item.lastUsedAt.Before(s.leastRecent) {
			s.leastRecent = item.lastUsedAt
		}
	}
	return s
}

func (s cacheTelemetry) write(w io.Writer) {
	now := time.Now()
	for _, g := range []struct {
		name, help string
		value      int64
	}{
		{"maven_proxy_cache_bytes", "Bytes occupied by committed local cache entries, including their headers.", s.bytes},
		{"maven_proxy_cache_max_bytes", "Configured byte limit for committed local cache entries.", s.maxBytes},
		{"maven_proxy_cache_oldest_entry_age_seconds", "Age of the oldest retained local cache entry, or zero when empty.", ageSeconds(now, s.oldest)},
		{"maven_proxy_cache_longest_idle_seconds", "Time since the least recently used local cache entry was last used, or zero when empty.", ageSeconds(now, s.leastRecent)},
	} {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", g.name, g.help, g.name, g.name, g.value)
	}
	const diskFull = "maven_proxy_cache_disk_full_total"
	fmt.Fprintf(w, "# HELP %s Local cache write failures due to exhausted filesystem space or quota.\n# TYPE %s counter\n%s %d\n",
		diskFull, diskFull, diskFull, s.diskFull)
	const residence = "maven_proxy_cache_eviction_residence_seconds"
	fmt.Fprintf(w, "# HELP %s Time from local cache admission to eviction by a configured limit.\n# TYPE %s histogram\n", residence, residence)
	for reason, label := range [...]string{evictionBytes: "bytes", evictionEntries: "entries"} {
		h := &s.evictions[reason]
		var total uint64
		for i, bound := range cacheResidenceBounds {
			total += h.bins[i]
			fmt.Fprintf(w, "%s_bucket{reason=\"%s\",le=\"%d\"} %d\n", residence, label, bound/time.Second, total)
		}
		total += h.bins[len(cacheResidenceBounds)]
		fmt.Fprintf(w, "%s_bucket{reason=\"%s\",le=\"+Inf\"} %d\n", residence, label, total)
		fmt.Fprintf(w, "%s_sum{reason=\"%s\"} %g\n%s_count{reason=\"%s\"} %d\n", residence, label, h.seconds, residence, label, total)
	}
}

func ageSeconds(now, since time.Time) int64 {
	if since.IsZero() {
		return 0
	}
	return int64(max(now.Sub(since), 0) / time.Second)
}
