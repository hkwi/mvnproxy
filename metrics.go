package main

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
)

type responseCodes [500]atomic.Uint64

func (c *responseCodes) add(code int) {
	if code >= 100 && code < 600 {
		c[code-100].Add(1)
	}
}

func (c *responseCodes) write(w io.Writer, name, labels string) {
	for i := range c {
		if n := c[i].Load(); n != 0 {
			fmt.Fprintf(w, "%s{code=\"%d\"%s} %d\n", name, i+100, labels, n)
		}
	}
}

type upstreamStats struct {
	name      string
	responses map[string]*responseCodes
}

type metrics struct {
	redirectCacheHits                                                                                                atomic.Uint64
	s3Retries, s3Failures                                                                                            atomic.Uint64
	repositoryUsage                                                                                                  repositoryUsage
	requests, hits, fills, joined, negativeHits, upstreamRequests, redirects, routedRedirects, rateLimited, failures atomic.Uint64
	negativeExtended, negativeDurable, negativeExpired, negativeEvicted                                              atomic.Uint64
	upstreams                                                                                                        map[string]*upstreamStats
}

func (m *metrics) trackUpstream(u *originResolver) {
	name := u.metricName
	stats := &upstreamStats{name: name, responses: make(map[string]*responseCodes, len(u.allowed))}
	for origin := range u.allowed {
		stats.responses[origin] = new(responseCodes)
	}
	if m.upstreams == nil {
		m.upstreams = make(map[string]*upstreamStats)
	}
	m.upstreams[name] = stats
	u.stats = stats
}

var prometheusLabelEscaper = strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"")

func (m *metrics) serve(w http.ResponseWriter, cache *diskCache, activeFills int) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, v := range []struct {
		name  string
		count *atomic.Uint64
	}{
		{"requests", &m.requests}, {"hits", &m.hits}, {"fills", &m.fills},
		{"joined", &m.joined}, {"negative_hits", &m.negativeHits}, {"upstream_requests", &m.upstreamRequests},
		{"s3_cache_retries", &m.s3Retries}, {"s3_cache_failures", &m.s3Failures},
		{"redirect_cache_hits", &m.redirectCacheHits},
		{"negative_extended", &m.negativeExtended}, {"negative_durable", &m.negativeDurable},
		{"negative_expired", &m.negativeExpired},
		{"negative_evicted", &m.negativeEvicted}, {"redirects", &m.redirects}, {"routed_redirects", &m.routedRedirects}, {"upstream_429", &m.rateLimited}, {"failures", &m.failures},
	} {
		fmt.Fprintf(w, "maven_proxy_%s_total %d\n", v.name, v.count.Load())
	}
	fmt.Fprintf(w, "# TYPE maven_proxy_active_fills gauge\nmaven_proxy_active_fills %d\n", activeFills)
	cache.telemetry().write(w)
	const responses = "maven_proxy_upstream_responses_total"
	fmt.Fprintf(w, "# TYPE %s counter\n", responses)
	for _, name := range slices.Sorted(maps.Keys(m.upstreams)) {
		stats := m.upstreams[name]
		upstream := `,upstream="` + prometheusLabelEscaper.Replace(name) + `"`
		for _, origin := range slices.Sorted(maps.Keys(stats.responses)) {
			labels := upstream + `,origin="` + prometheusLabelEscaper.Replace(origin) + `"`
			stats.responses[origin].write(w, responses, labels)
		}
	}
	m.repositoryUsage.write(w, cache)
}
