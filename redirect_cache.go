package main

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

func redirectRecordFor(resp *http.Response, next *url.URL, source, endpoint string, lifetime time.Duration) record {
	if !mayStore(resp.Header) || next.RawQuery != "" || next.ForceQuery {
		return record{}
	}
	location := *next
	location.Fragment, location.RawFragment = "", ""
	if len(location.String()) > 2048 {
		return record{}
	}
	now := time.Now()
	ttl, ok := redirectFreshness(resp, now, lifetime)
	if !ok {
		return record{}
	}
	control := strings.Join(resp.Header.Values("Cache-Control"), ",")
	directives, valid := redirectDirectives(control)
	staleAllowed := valid && len(directives["no-cache"]) == 0 && len(directives["must-revalidate"]) == 0 &&
		len(directives["proxy-revalidate"]) == 0 && len(directives["s-maxage"]) == 0
	return record{
		StoredAt: now, Source: source, Endpoint: endpoint, ComponentID: noCachedComponent,
		CacheControl: smallHeader(control), RedirectURL: location.String(), RedirectCode: resp.StatusCode,
		RedirectTTL: ttl, RedirectStaleAllowed: staleAllowed,
	}
}

func redirectFreshness(resp *http.Response, now time.Time, lifetime time.Duration) (time.Duration, bool) {
	h := resp.Header
	control, valid := redirectDirectives(strings.Join(h.Values("Cache-Control"), ","))
	if !valid {
		return 0, false
	}
	date, err := http.ParseTime(h.Get("Date"))
	if err != nil {
		date = now
	}
	freshness := lifetime
	var explicit bool
	for _, name := range []string{"s-maxage", "max-age"} {
		seconds, found, valid := redirectMaxAge(control, name)
		if !valid {
			return 0, false
		}
		if found {
			freshness, explicit = seconds, true
			break
		}
	}
	if !explicit {
		if expires, err := http.ParseTime(h.Get("Expires")); err == nil {
			freshness, explicit = expires.Sub(date), true
		} else if h.Get("Expires") != "" {
			return 0, false
		}
	}
	if !explicit && resp.StatusCode != http.StatusMovedPermanently && resp.StatusCode != http.StatusPermanentRedirect &&
		len(control["public"]) == 0 {
		return 0, false
	}
	if len(control["no-cache"]) != 0 {
		return 0, true
	}
	age := max(now.Sub(date), 0)
	if raw := h.Get("Age"); raw != "" {
		seconds, ok := redirectSeconds(raw)
		if !ok {
			return 0, false
		}
		age = max(age, seconds)
	}
	return min(lifetime, max(0, max(freshness, 0)-age)), true
}

func redirectDirectives(raw string) (map[string][]string, bool) {
	directives := make(map[string][]string)
	start := 0
	var quoted, escaped bool
	add := func(end int) {
		key, value, _ := strings.Cut(raw[start:end], "=")
		key = strings.ToLower(strings.TrimSpace(key))
		directives[key] = append(directives[key], strings.TrimSpace(value))
	}
	for i, c := range raw {
		switch {
		case escaped:
			escaped = false
		case quoted && c == '\\':
			escaped = true
		case c == '"':
			quoted = !quoted
		case !quoted && c == ',':
			add(i)
			start = i + 1
		}
	}
	add(len(raw))
	return directives, !quoted
}

func redirectMaxAge(control map[string][]string, name string) (time.Duration, bool, bool) {
	values := control[name]
	if len(values) != 1 {
		return 0, false, len(values) == 0
	}
	value := values[0]
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		value = value[1 : len(value)-1]
	}
	seconds, ok := redirectSeconds(value)
	return seconds, true, ok
}

func redirectSeconds(raw string) (time.Duration, bool) {
	seconds, err := strconv.ParseUint(raw, 10, 64)
	const maxAge = uint64(1<<63-1) / uint64(time.Second)
	return time.Duration(min(seconds, maxAge)) * time.Second, err == nil
}

func (p *proxy) resolveRedirectCache(ctx context.Context, object originObject, source sourceEndpoint, method string, old *record, budget int) upstreamResult {
	if budget <= 0 || object.exactURL != nil {
		return p.endpoint(ctx, object, source, method, old, budget, false)
	}
	r := object.host.resolver
	from := source.objectURL(object.path)
	key := digest("redirect\x00" + object.cacheKey() + "\x00" + from.String())
	snap, err := p.readCache(ctx, r, key)
	if err != nil {
		logResolution(ctx, resolutionStep{Event: "redirect_cache_lookup", Origin: origin(&from), Outcome: "lookup_failed"})
		return p.endpoint(ctx, object, source, method, old, budget, false)
	}
	entry := snap.entry
	if entry.file != nil {
		defer entry.file.Close()
	}
	cached := entry.file != nil && entry.meta.RedirectURL != "" && entry.meta.Endpoint == source.id
	var route *redirectedObject
	if cached {
		m := object.mavenPath()
		eager := m.mutable() && p.eagerChecks.matches(m)
		life := min(entry.meta.RedirectTTL, r.lifetime(m, eager))
		if next, err := url.Parse(entry.meta.RedirectURL); err == nil && validRedirect(&from, next) {
			route, _ = p.routedRedirect(object, &from, next)
			if route != nil && route.exactURL != nil {
				route = nil
			}
		}
		if route != nil && time.Since(entry.meta.StoredAt) < life && life > 0 {
			return p.useRedirectCache(ctx, &from, entry, route, "fresh")
		}
		reason := "expired"
		if route == nil {
			reason = "invalid_route"
		}
		revalidateMethod := method
		if method == http.MethodGet {
			revalidateMethod = http.MethodHead
		}
		logResolution(ctx, resolutionStep{Event: "redirect_cache_revalidate", Method: revalidateMethod,
			Origin: origin(&from), Status: entry.meta.RedirectCode, Reason: reason, CacheAge: cacheAgeSeconds(entry.meta.StoredAt)})
		if method == http.MethodGet {
			probe := p.endpoint(ctx, object, source, http.MethodHead, nil, budget, true)
			if probe.response != nil {
				probe.response.Body.Close()
			}
			if probe.redirect != nil {
				updated := probe.redirectRecord
				if updated.RedirectURL != "" &&
					(updated.RedirectCode != entry.meta.RedirectCode || updated.RedirectURL != entry.meta.RedirectURL) {
					p.log.Info("cached redirect changed during revalidation", "origin", origin(&from),
						"path", from.EscapedPath(), "previous_status", entry.meta.RedirectCode, "status", updated.RedirectCode)
				}
				p.updateRedirectCache(key, snap.etag, updated)
				return probe
			}
			if probe.failure.status == http.StatusTooManyRequests {
				return p.redirectOnRateLimit(ctx, object, &from, entry, route, probe)
			}
			if ctx.Err() != nil {
				return upstreamResult{failure: failure{status: http.StatusGatewayTimeout}}
			}
		}
	} else {
		logResolution(ctx, resolutionStep{Event: "redirect_cache_lookup", Origin: origin(&from), Outcome: "no_cached_route"})
	}
	result := p.endpoint(ctx, object, source, method, old, budget, false)
	if cached && result.failure.status == http.StatusTooManyRequests {
		return p.redirectOnRateLimit(ctx, object, &from, entry, route, result)
	}
	if result.redirect != nil && (method == http.MethodGet || cached) &&
		(cached || result.redirectRecord.RedirectURL != "") {
		p.updateRedirectCache(key, snap.etag, result.redirectRecord)
	} else if cached && method == http.MethodGet && result.response != nil {
		switch result.response.StatusCode {
		case http.StatusOK, http.StatusNotFound, http.StatusGone:
			p.updateRedirectCache(key, snap.etag, record{})
		}
	}
	return result
}

func (p *proxy) useRedirectCache(ctx context.Context, from *url.URL, entry diskEntry, route *redirectedObject, freshness string) upstreamResult {
	route.hops = 1
	if file, ok := entry.file.(*localCacheFile); ok {
		file.markUsed()
	}
	p.metrics.redirectCacheHits.Add(1)
	logResolution(ctx, resolutionStep{Event: "redirect_cache_used", Origin: origin(from), Host: route.host.name,
		Status: entry.meta.RedirectCode, Route: "origin", Outcome: freshness, CacheAge: cacheAgeSeconds(entry.meta.StoredAt)})
	return upstreamResult{redirect: route}
}

func (p *proxy) redirectOnRateLimit(ctx context.Context, object originObject, from *url.URL, entry diskEntry, route *redirectedObject, result upstreamResult) upstreamResult {
	r := object.host.resolver
	var reason string
	switch {
	case route == nil:
		reason = "invalid_route"
	case r.staleIfRateLimited == nil:
		reason = "stale_if_rate_limited_not_configured"
	case !entry.meta.RedirectStaleAllowed:
		reason = "redirect_stale_not_permitted"
	default:
		life := min(entry.meta.RedirectTTL, r.lifetime(object.mavenPath(), false))
		reason = r.staleRefusalUntil(entry.meta.StoredAt.Add(life), result.failure)
	}
	outcome := "refused"
	if reason == "" {
		outcome = "used"
	}
	logResolution(ctx, resolutionStep{Event: "stale_decision", Origin: origin(from), CacheKind: "redirect",
		Status: entry.meta.RedirectCode, CauseStatus: result.failure.status, Outcome: outcome, Reason: reason,
		Policy: "stale_if_rate_limited", CacheControl: entry.meta.CacheControl, CacheAge: cacheAgeSeconds(entry.meta.StoredAt)})
	if reason == "" {
		return p.useRedirectCache(ctx, from, entry, route, "stale")
	}
	return result
}

func (p *proxy) updateRedirectCache(key, etag string, meta record) {
	if meta.RedirectURL == "" {
		if p.shared == nil || p.commitShared(key, etag, s3Record{}, nil) {
			p.invalidateLocal(key)
		}
		return
	}
	tmp, err := p.cache.staging()
	if err != nil {
		p.log.Warn("redirect cache staging failed", "key", key, "error", err)
		return
	}
	defer tmp.Close()
	defer os.Remove(tmp.Name())
	if p.shared == nil || p.commitShared(key, etag, s3Record{Positive: &meta}, tmp) {
		if err := p.cache.commit(tmp, key, meta); err != nil {
			p.log.Warn("redirect cache commit failed", "key", key, "error", err)
		}
	}
}
