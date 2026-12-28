package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

func (r *originResolver) objectKey(object string) string {
	return r.objectKeyThrough(object, r.egressScope)
}

func (r *originResolver) objectKeyThrough(object, scope string) string {
	if scope != "" {
		object = "egress\x00" + scope + "\x00" + object
	}
	return digest(r.cacheKey + "\x00" + object)
}

func (r *originResolver) componentID(object string) string {
	m := r.mavenPath(object)
	version, ok := m.componentVersion(object)
	if !ok {
		return noCachedComponent
	}
	return digest(strings.Join([]string{r.cacheKey, m.base, m.release.groupID(), m.release.artifact, version}, "\x00"))
}

func (r *originResolver) accepts(cached record) bool {
	return cached.Source == r.sourceID && r.hasEndpoint(cached.Endpoint)
}

func (r *originResolver) matchMavenRoot(object string) (string, bool) {
	for _, prefix := range r.mavenPaths {
		if strings.HasPrefix(object, prefix) {
			return prefix, true
		}
	}
	return "", false
}

func (r *originResolver) mavenPath(object string) mavenPath {
	prefix, ok := r.matchMavenRoot(object)
	if !ok {
		return mavenPath{}
	}
	m := classifyMavenPath(object[len(prefix):])
	m.base = prefix
	return m
}

type proxy struct {
	serverConfig
	*upstreamClient
	ctx                  context.Context
	cache                *diskCache
	shared               *s3Cache
	eagerChecks          *eagerCheckRegistry
	instances            []*originResolver
	clientMounts         clientMounts
	combinedRepositories []*combinedRepository
	negative             *negativeCache
	sourcePeers          map[sourcePeerKey][]*originResolver

	fillsMu     sync.Mutex
	workers     sync.WaitGroup
	activeFills int
	fills       map[string]*fill
}

func newProxy(ctx context.Context, c config, logger *slog.Logger) (*proxy, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	routes, err := compileOrigins(c.serverConfig, c.hosts)
	if err != nil {
		return nil, err
	}
	combined, err := compileCombinedRepositories(c.Combined, routes.mounts)
	if err != nil {
		return nil, err
	}
	p := &proxy{
		serverConfig: c.serverConfig,
		ctx:          ctx, instances: routes.instances,
		fills: make(map[string]*fill), clientMounts: routes.mounts,
		combinedRepositories: combined,
		sourcePeers:          indexSourcePeers(routes),
		upstreamClient: &upstreamClient{
			queueTimeout: time.Duration(c.QueueTimeout), defaultCooldown: time.Duration(c.DefaultCooldown),
			destinations: make(map[string]*gate), hostNames: routes.names, log: logger, metrics: &metrics{},
		},
	}
	groups := make(map[*originResolver]*gate, len(routes.instances))
	for address, host := range routes.names {
		g := groups[host.resolver]
		if g == nil {
			g = newGate(c.OriginConcurrent)
			groups[host.resolver] = g
		}
		p.destinations[address] = g
	}
	for _, r := range routes.instances {
		p.metrics.trackUpstream(r)
		for dest := range r.allowed {
			if p.destinations[dest] == nil {
				p.destinations[dest] = newGate(c.OriginConcurrent)
			}
		}
	}
	return p, nil
}

func (p *proxy) openStorage() error {
	var err error
	local := p.serverConfig
	if local.S3Cache != nil {
		p.shared, err = newS3Cache(p.ctx, local, p.metrics, p.log)
		if err != nil {
			return err
		}
		p.upstreamClient.shared = p.shared
		c := local.S3Cache
		local.CacheDir = filepath.Join(local.CacheDir, "s3-"+digest(strings.TrimSuffix(c.Endpoint, "/")+"\x00"+c.Bucket+"\x00"+strings.TrimSuffix(c.Prefix, "/")))
	}
	p.cache, err = openCache(local)
	if err == nil {
		p.negative, err = openNegativeCache(local, p.cache.stage, p.log, p.metrics)
	}
	if err == nil {
		p.eagerChecks, err = openEagerCheckRegistry(p.CacheDir, p.cache.stage)
	}
	if err == nil && len(p.combinedRepositories) != 0 {
		err = os.MkdirAll(p.combinedRouteDir(), 0700)
	}
	return err
}

func (p *proxy) closeIdleConnections() {
	if p.shared != nil && p.shared.transport != nil {
		p.shared.transport.CloseIdleConnections()
	}
	for _, r := range p.instances {
		for _, tr := range r.transports {
			tr.CloseIdleConnections()
		}
	}
}

func (p *proxy) awaitWorkers(ctx context.Context) {
	// After cancellation, this lock drains joiners that could still call Add.
	p.fillsMu.Lock()
	p.fillsMu.Unlock()
	done := make(chan struct{})
	go func() {
		p.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		p.log.Warn("cache fill shutdown deadline reached")
	}
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	host, object, ok := p.clientMounts.lookup(req.URL.Path)
	combined, relative := p.lookupCombined(req.URL.Path)
	if ok || combined != nil {
		p.metrics.repositoryUsage.add(time.Now())
	}
	if req.URL.Path == eagerChecksPath && req.URL.RawPath == "" {
		p.serveEagerChecks(w, req)
		return
	}
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeFailure(w, failure{status: http.StatusMethodNotAllowed})
		return
	}
	if req.URL.Path == "/healthz" {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		return
	}
	if req.URL.Path == "/metrics" {
		if req.Method == http.MethodGet {
			p.metrics.serve(w, p.cache, p.fillCount())
		}
		return
	}
	if !ok && combined == nil {
		writeFailure(w, failure{status: http.StatusNotFound})
		return
	}
	if combined != nil {
		object = relative
	}
	if !validPath(object) || req.URL.RawPath != "" || req.URL.RawQuery != "" || req.URL.ForceQuery {
		writeFailure(w, failure{status: http.StatusBadRequest})
		return
	}
	if combined != nil {
		p.serveCombined(w, req, combined, object)
		return
	}
	p.serveOrigin(w, req, originObject{host: host, path: object})
}

func (p *proxy) serveOrigin(w http.ResponseWriter, req *http.Request, target originObject) {
	r, object := target.host.resolver, target.path
	if _, allowed := r.matchMavenRoot(object); !allowed || !validPath(object) {
		writeFailure(w, failure{status: http.StatusNotFound})
		return
	}
	p.metrics.requests.Add(1)
	if req.Method == http.MethodHead {
		p.serveHead(w, req, target)
		return
	}
	snap, err := p.readCache(req.Context(), r, target.cacheKey())
	if err != nil {
		p.serveStorageFailure(w, req, target)
		return
	}
	if entry := snap.entry; entry.file != nil {
		if p.usePositive(target, entry.meta) {
			defer entry.file.Close()
			p.metrics.hits.Add(1)
			serveEntry(w, req, object, entry, "HIT")
			return
		}
		entry.file.Close()
	}
	f, joined := p.join(target)
	if f == nil {
		p.replyFailure(w, failure{status: http.StatusServiceUnavailable})
		return
	}
	defer f.release()
	label := "MISS"
	if joined {
		label = "COALESCED"
	}
	p.serveFill(w, req, f, object, label)
}

func (p *proxy) replyFailure(w http.ResponseWriter, fail failure) {
	if fail.status != http.StatusNotFound {
		p.metrics.failures.Add(1)
	}
	writeFailure(w, fail)
}

func writeFailure(w http.ResponseWriter, fail failure) {
	w.Header().Set("Cache-Control", "no-store")
	if fail.stale {
		setStaleHeaders(w.Header())
	}
	if fail.status == http.StatusTooManyRequests {
		left := time.Until(fail.until)
		sec := max(int64(0), int64(left/time.Second))
		if left > 0 && left%time.Second != 0 {
			sec++
		}
		w.Header().Set("Retry-After", strconv.FormatInt(sec, 10))
		if fail.cooldownRejections != 0 {
			w.Header().Set("X-Mvnproxy-Circuit-Breaker", "open")
			w.Header().Set("X-Mvnproxy-Cooldown-Rejections", strconv.FormatUint(fail.cooldownRejections, 10))
		}
	}
	http.Error(w, http.StatusText(fail.status), fail.status)
}

func (p *proxy) open(key string) diskEntry {
	entry, err := p.cache.open(key)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		p.log.Warn("cache read failed", "key", key, "error", err)
	}
	return entry
}

func (p *proxy) openFor(r *originResolver, key string) diskEntry {
	entry := p.open(key)
	if entry.file != nil && !r.accepts(entry.meta) {
		entry.file.Close()
		return diskEntry{}
	}
	return entry
}

var storageUnavailable = failure{status: http.StatusServiceUnavailable}

func (p *proxy) readCache(ctx context.Context, r *originResolver, key string) (cacheSnapshot, error) {
	if p.shared == nil {
		return cacheSnapshot{entry: p.openFor(r, key), miss: p.negative.lookup(key, time.Now(), true)}, nil
	}
	snap, err := p.shared.open(ctx, key)
	if err != nil {
		p.metrics.s3Failures.Add(1)
		p.log.Warn("shared cache lookup failed", "key", key, "error", err)
		return cacheSnapshot{}, err
	}
	if snap.entry.file != nil && !r.accepts(snap.entry.meta) {
		snap.entry.file.Close()
		snap.entry = diskEntry{}
	}
	if f, ok := snap.entry.file.(*s3Reader); ok {
		meta := snap.entry.meta
		f.localCopy = func() diskEntry {
			local := p.openFor(r, key)
			if local.file != nil && local.meta != meta {
				local.file.Close()
				return diskEntry{}
			}
			return local
		}
	}
	return snap, nil
}

func (p *proxy) serveStorageFailure(w http.ResponseWriter, req *http.Request, target originObject) {
	if old := p.openFor(target.host.resolver, target.cacheKey()); old.file != nil {
		defer old.file.Close()
		if mayServeStale(old, target, storageUnavailable) {
			serveEntry(w, req, target.path, old, "STALE")
			return
		}
	}
	p.replyFailure(w, storageUnavailable)
}

func isFresh(r record, ttl time.Duration) bool {
	return ttl > 0 && time.Since(r.StoredAt) < ttl && !hasDirective(r.CacheControl, "no-cache")
}

func (p *proxy) usePositive(target originObject, cached record) bool {
	r, m := target.host.resolver, target.mavenPath()
	eager := m.mutable() && p.eagerChecks.matches(m)
	return (!eager || cached.Endpoint == r.authority.id) && r.freshPositive(m, cached, eager)
}

func (r *originResolver) freshPositive(m mavenPath, cached record, eager bool) bool {
	if m.kind == mavenRelease && r.immutable && !hasDirective(cached.CacheControl, "no-cache") {
		return true
	}
	return isFresh(cached, r.lifetime(m, eager))
}

func mayServeStale(entry diskEntry, target originObject, fail failure) bool {
	r := target.host.resolver
	if entry.file == nil || hasDirective(entry.meta.CacheControl, "no-cache", "must-revalidate", "proxy-revalidate") {
		return false
	}
	return r.mayServeStaleUntil(entry.meta.StoredAt.Add(r.lifetime(target.mavenPath(), false)), fail)
}

func (r *originResolver) mayServeStaleUntil(until time.Time, fail failure) bool {
	return (fail.status == http.StatusTooManyRequests || fail.status >= 500) &&
		!until.IsZero() && r.staleIfError > 0 && time.Since(until) <= r.staleIfError
}

func (p *proxy) serveHead(w http.ResponseWriter, req *http.Request, target originObject) {
	ctx, cancel := context.WithTimeout(req.Context(), time.Duration(p.FetchTimeout))
	defer cancel()
	budget := p.MaxRedirects
	visited := make(map[string]bool)
	for {
		r, key := target.host.resolver, target.cacheKey()
		if visited[key] {
			p.replyFailure(w, failure{status: http.StatusBadGateway})
			return
		}
		visited[key] = true
		snap, err := p.readCache(ctx, r, key)
		if err != nil {
			p.serveStorageFailure(w, req, target)
			return
		}
		old := snap.entry
		var oldMeta *record
		if old.file != nil {
			oldMeta = &old.meta
		}
		if oldMeta != nil && p.usePositive(target, *oldMeta) {
			p.metrics.hits.Add(1)
			serveEntry(w, req, target.path, old, "HIT")
			old.file.Close()
			return
		}
		result := p.resolve(ctx, target, http.MethodHead, oldMeta, snap.miss, budget)
		if mayServeStale(old, target, result.failure) {
			serveEntry(w, req, target.path, old, "STALE")
			old.file.Close()
			return
		}
		if old.file != nil {
			old.file.Close()
		}
		if next := result.redirect; next != nil {
			target = next.originObject
			budget -= next.hops
			continue
		}
		if result.cached.file != nil {
			p.metrics.hits.Add(1)
			serveEntry(w, req, target.path, result.cached, "HIT")
			result.cached.file.Close()
			return
		}
		if result.response == nil {
			p.replyFailure(w, p.withStaleMiss(r, snap.miss, result.failure))
			return
		}
		defer result.response.Body.Close()
		meta := responseRecord(result)
		setHeaders(w, meta, "MISS")
		if meta.Length >= 0 {
			w.Header().Set("Content-Length", strconv.FormatInt(meta.Length, 10))
		}
		w.WriteHeader(http.StatusOK)
		return
	}
}

type resolved struct {
	upstreamResult
	source string
}

func (p *proxy) resolve(ctx context.Context, target originObject, method string, old *record, miss absence, budget int) resolved {
	missResult := resolved{upstreamResult: upstreamResult{failure: failure{status: http.StatusNotFound}}}
	u, object := target.host.resolver, target.path
	if ctx.Err() != nil {
		return resolved{upstreamResult: upstreamResult{failure: failure{status: http.StatusGatewayTimeout}}}
	}
	if !u.includes(object) {
		return missResult
	}
	if matches(u.absent, object) {
		p.metrics.negativeHits.Add(1)
		return missResult
	}
	m := target.mavenPath()
	registered := p.eagerChecks.matches(m)
	key := target.cacheKey()
	now := time.Now()
	if !u.hasEndpoint(miss.Endpoint) {
		miss = absence{}
	}
	freshMiss := now.Before(miss.Until)
	eagerCheckDue := registered && (miss.Endpoint != u.authority.id || !now.Before(miss.CheckedAt.Add(u.eagerCache.negative)))
	originOnly := !miss.Until.IsZero() && (!freshMiss || eagerCheckDue) ||
		old != nil && m.mutable()
	if freshMiss && !originOnly {
		p.metrics.negativeHits.Add(1)
		return missResult
	}
	plan := sourcePlan{
		originOnly: originOnly || target.exactURL != nil, verifyMirror: registered, mutable: m.mutable(),
		reuseShared: old == nil && miss.Until.IsZero() && target.exactURL == nil,
	}
	if method == http.MethodHead {
		old = nil
	}
	result := p.resolveUpstream(ctx, target, method, old, budget, plan)
	if result.failure.status == http.StatusNotFound {
		if result.cachedMiss {
			p.metrics.negativeHits.Add(1)
		}
		if p.shared == nil {
			p.rememberMiss(ctx, target, key, result)
		}
	} else if result.failure.status != 0 && freshMiss && originOnly {
		p.metrics.negativeHits.Add(1)
		return missResult
	}
	return resolved{result, u.sourceID}
}

type sourcePlan struct {
	originOnly, verifyMirror, mutable, reuseShared bool
}

func (p *proxy) resolveUpstream(ctx context.Context, target originObject, method string, old *record, budget int, plan sourcePlan) upstreamResult {
	u := target.host.resolver
	authority := target.host.authorityEndpoint()
	failed := failure{status: http.StatusNotFound}
	sources := u.mirrors
	if plan.originOnly {
		sources = nil
	}
	for i := 0; i <= len(sources); i++ {
		source := authority
		if i < len(sources) {
			source = sources[i]
		}
		var result upstreamResult
		var stop bool
		if plan.reuseShared && ctx.Err() == nil {
			result = p.reuseSource(ctx, target, source, plan.verifyMirror)
			if result.failure == storageUnavailable {
				return result
			}
		}
		if result.endpoint == "" {
			result, stop = p.trySource(ctx, target, source, method, old, budget)
		}
		if result.endpoint != "" {
			if plan.verifyMirror && source.id != u.authority.id && result.endpoint != u.authority.id && result.redirect == nil &&
				(plan.mutable || result.failure.status == http.StatusNotFound) {
				check, _ := p.trySource(ctx, target, authority, method, old, budget)
				if check.endpoint != "" {
					if result.response != nil {
						result.response.Body.Close()
					}
					if result.cached.file != nil {
						result.cached.file.Close()
					}
					result = check
				}
			}
			return result
		}
		failed = preferFailure(failed, result.failure)
		if stop || ctx.Err() != nil {
			break
		}
	}
	return upstreamResult{failure: failed}
}

func (p *proxy) trySource(ctx context.Context, target originObject, source sourceEndpoint, method string, old *record, budget int) (upstreamResult, bool) {
	u := target.host.resolver
	result := p.resolveRedirectCache(ctx, target, source, method, old, budget)
	if result.redirect != nil {
		result.endpoint = source.id
		return result, false
	}
	if result.response == nil {
		return result, false
	}
	resp := result.response
	switch resp.StatusCode {
	case http.StatusOK:
		if enc := resp.Header.Get("Content-Encoding"); enc == "" || strings.EqualFold(enc, "identity") {
			return result, false
		}
	case http.StatusNotModified:
		if old != nil && old.Source == u.sourceID && old.Target == result.target &&
			(old.ETag != "" || old.LastModified != "") {
			return result, false
		}
	case http.StatusNotFound, http.StatusGone:
		resp.Body.Close()
		cacheControl := strings.Join(resp.Header.Values("Cache-Control"), ", ")
		if !mayStore(resp.Header) || hasDirective(cacheControl, "no-cache") {
			result.target = ""
		}
		return upstreamResult{
			endpoint: result.endpoint, target: result.target, checkedAt: time.Now(),
			mustRevalidate: hasDirective(cacheControl, "must-revalidate", "proxy-revalidate"),
			failure:        failure{status: http.StatusNotFound},
		}, false
	}
	resp.Body.Close()
	p.log.Warn("upstream response refused", "upstream", u.sourceID, "status", resp.StatusCode)
	return upstreamResult{failure: failure{status: http.StatusBadGateway}},
		resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden
}

func preferFailure(a, b failure) failure {
	if b.status == http.StatusTooManyRequests && (a.status != http.StatusTooManyRequests || b.until.Before(a.until)) {
		return b
	}
	if a.status == http.StatusTooManyRequests || b.status == http.StatusNotFound {
		return a
	}
	return b
}

func responseRecord(r resolved) record {
	h := r.response.Header
	kind := smallHeader(h.Get("Content-Type"))
	if kind == "" {
		kind = "application/octet-stream"
	}
	return record{
		StoredAt: time.Now(), Source: r.source, Target: r.target, Endpoint: r.endpoint, Length: r.response.ContentLength,
		ContentType: kind, ETag: smallHeader(h.Get("ETag")), LastModified: smallHeader(h.Get("Last-Modified")),
		CacheControl: smallHeader(strings.Join(h.Values("Cache-Control"), ", ")),
	}
}

func smallHeader(s string) string {
	if len(s) > 512 {
		return ""
	}
	return s
}

func setHeaders(w http.ResponseWriter, r record, label string) {
	h := w.Header()
	h.Set("Content-Type", r.ContentType)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "default-src 'none'; sandbox")
	if r.ETag != "" {
		h.Set("ETag", r.ETag)
	}
	if r.LastModified != "" {
		h.Set("Last-Modified", r.LastModified)
	}
	if label == "STALE" {
		setStaleHeaders(h)
		h.Set("Cache-Control", "no-cache")
		return
	}
	h.Set("X-Cache", label)
	if r.CacheControl != "" {
		h.Set("Cache-Control", r.CacheControl)
	}
}

func setStaleHeaders(h http.Header) {
	h.Set("X-Cache", "STALE")
	h.Set("Warning", `110 maven-cache-proxy "Response is stale"`)
}

type cacheResponseWriter struct {
	http.ResponseWriter
	file *localCacheFile
}

func trackCacheResponse(w http.ResponseWriter, file cacheReader) http.ResponseWriter {
	if local, ok := file.(*localCacheFile); ok {
		return &cacheResponseWriter{ResponseWriter: w, file: local}
	}
	return w
}

func (w *cacheResponseWriter) WriteHeader(status int) {
	if status >= 200 && status < 300 || status == http.StatusNotModified {
		w.file.markUsed()
	}
	w.ResponseWriter.WriteHeader(status)
}

func serveEntry(w http.ResponseWriter, req *http.Request, object string, entry diskEntry, label string) {
	setHeaders(w, entry.meta, label)
	mod, _ := http.ParseTime(entry.meta.LastModified)
	if f, ok := entry.file.(*s3Reader); ok {
		f.serve(w, req, object, mod, entry.meta.Length)
		return
	}
	http.ServeContent(trackCacheResponse(w, entry.file), req, path.Base(object), mod,
		io.NewSectionReader(entry.file, headerSize, entry.meta.Length))
}
