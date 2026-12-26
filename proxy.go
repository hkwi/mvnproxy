package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

type repository struct {
	name         string
	key          string
	upstreams    []*upstream
	releaseTTL   time.Duration
	metadataTTL  time.Duration
	snapshotTTL  time.Duration
	staleIfError time.Duration
	mavenPaths   []string
	byHost       bool
}

func (r repository) objectKey(object string) string {
	return digest(r.key + "\x00" + object)
}

func (r repository) componentID(object string) string {
	m := r.mavenPath(object)
	version, ok := m.componentVersion(object)
	if !ok {
		return noCachedComponent
	}
	return digest(strings.Join([]string{r.key, m.base, m.release.groupID(), m.release.artifact, version}, "\x00"))
}

func (r repository) accepts(cached record) bool {
	if !r.byHost {
		return true
	}
	for _, u := range r.upstreams {
		if u.name == cached.Source {
			return u.hasEndpoint(cached.Endpoint)
		}
	}
	return false
}

func (r repository) lifetime(p string) time.Duration {
	switch r.mavenPath(p).kind {
	case mavenMetadata:
		return r.metadataTTL
	case mavenSnapshot:
		return r.snapshotTTL
	default:
		return r.releaseTTL
	}
}

func (r repository) mavenPath(object string) mavenPath {
	for _, prefix := range r.mavenPaths {
		if relative, ok := strings.CutPrefix(object, prefix); ok {
			m := classifyMavenPath(relative)
			m.base = prefix
			return m
		}
	}
	return classifyMavenPath(object)
}

type proxy struct {
	*upstreamSet
	ctx          context.Context
	cache        *diskCache
	token        string
	adminToken   string
	eagerChecks  *eagerCheckRegistry
	repositories map[string]repository
	clientMounts clientMounts
	negative     *negativeCache
	fillsMu      sync.Mutex
	workers      sync.WaitGroup
	activeFills  int
	fills        map[string]*fill
}

func newProxy(ctx context.Context, c config, logger *slog.Logger) (*proxy, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	token, err := secret(c.ClientTokenEnv)
	if err != nil {
		return nil, err
	}
	adminToken, err := secret(c.AdminTokenEnv)
	if err != nil {
		return nil, err
	}
	urls, err := compileRepositoryURLs(c)
	if err != nil {
		return nil, err
	}
	mounts, err := compileClientMounts(c)
	if err != nil {
		return nil, err
	}
	p := &proxy{
		ctx: ctx, token: token, adminToken: adminToken, repositories: make(map[string]repository), fills: make(map[string]*fill), clientMounts: mounts,
		upstreamSet: &upstreamSet{config: c, log: logger, origins: make(map[string]*gate), repositoryURLs: urls, metrics: &metrics{}},
	}
	upstreams := make(map[string]*upstream)
	for name, uc := range c.Upstreams {
		up, err := parseUpstream(c, name, uc)
		if err != nil {
			return nil, err
		}
		upstreams[name] = up
		p.metrics.trackUpstream(up, uc.host)
		for o := range up.allowed {
			if p.origins[o] == nil {
				p.origins[o] = newGate(c.OriginConcurrent)
			}
		}
	}
	for name, rc := range c.Repositories {
		r := repository{
			name: name, mavenPaths: rc.mavenPaths, byHost: rc.host != "",
			releaseTTL: ttl(rc.ReleaseTTL, 7*24*time.Hour), metadataTTL: ttl(rc.MetadataTTL, 5*time.Minute),
			snapshotTTL: ttl(rc.SnapshotTTL, time.Minute), staleIfError: ttl(rc.StaleIfError, 24*time.Hour),
		}
		var sources []upstreamConfig
		for _, up := range rc.Upstreams {
			r.upstreams = append(r.upstreams, upstreams[up])
			cfg := c.Upstreams[up].cacheScopeConfig()
			cfg.ReleaseNegativeTTL = nil
			cfg.UnverifiedReleaseNegativeTTL = nil
			sources = append(sources, cfg)
		}
		scope, err := json.Marshal(sources)
		if err != nil {
			return nil, err
		}
		if rc.host != "" {
			r.key = digest("host-v1\x00" + rc.host)
		} else {
			r.key = digest("v1\x00" + name + "\x00" + strings.Join(rc.Upstreams, "\x00") + "\x00" + string(scope))
		}
		p.repositories[name] = r
	}
	p.cache, err = openCache(c)
	if err == nil {
		p.negative, err = openNegativeCache(c, p.cache.stage, p.log, p.metrics)
	}
	if err == nil {
		p.eagerChecks, err = openEagerCheckRegistry(c.CacheDir, p.cache.stage)
	}
	if err != nil {
		p.closeIdleConnections()
		return nil, err
	}
	return p, nil
}

func (p *proxy) closeIdleConnections() {
	for _, r := range p.repositories {
		for _, up := range r.upstreams {
			for _, tr := range up.transports {
				tr.CloseIdleConnections()
			}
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
	name, object, ok := p.clientMounts.lookup(req.URL.Path)
	if ok {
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
	if p.token != "" {
		token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(p.token), []byte(token)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="maven-cache-proxy"`)
			writeFailure(w, failure{status: http.StatusUnauthorized})
			return
		}
	}
	if req.URL.Path == "/metrics" {
		if req.Method == http.MethodGet {
			p.metrics.serve(w, p.cache)
		}
		return
	}
	repo, exists := p.repositories[name]
	if !ok || !exists {
		writeFailure(w, failure{status: http.StatusNotFound})
		return
	}
	if !validPath(object) || req.URL.RawPath != "" || req.URL.RawQuery != "" || req.URL.ForceQuery {
		writeFailure(w, failure{status: http.StatusBadRequest})
		return
	}
	p.metrics.requests.Add(1)
	if req.Method == http.MethodHead {
		p.serveHead(w, req, repo, object)
		return
	}
	key := repo.objectKey(object)
	if entry := p.openFor(repo, key); entry.file != nil {
		if p.usePositive(repo, object, entry.meta) {
			defer entry.file.Close()
			p.metrics.hits.Add(1)
			serveEntry(w, req, object, entry, "HIT")
			return
		}
		entry.file.Close()
	}
	f, joined := p.join(repo, object, key)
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
	if fail.status == http.StatusTooManyRequests {
		left := time.Until(fail.until)
		sec := max(int64(0), int64(left/time.Second))
		if left > 0 && left%time.Second != 0 {
			sec++
		}
		w.Header().Set("Retry-After", strconv.FormatInt(sec, 10))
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

func (p *proxy) openFor(r repository, key string) diskEntry {
	entry := p.open(key)
	if entry.file != nil && !r.accepts(entry.meta) {
		entry.file.Close()
		return diskEntry{}
	}
	return entry
}

func isFresh(r record, ttl time.Duration) bool {
	return ttl > 0 && time.Since(r.StoredAt) < ttl && !hasDirective(r.CacheControl, "no-cache")
}

func (p *proxy) usePositive(r repository, object string, cached record) bool {
	m := r.mavenPath(object)
	for _, u := range r.upstreams {
		if cached.Source != u.name {
			continue
		}
		if m.kind == mavenRelease && u.immutable && !hasDirective(cached.CacheControl, "no-cache") {
			return true
		}
		if m.mutable() && u.authority.base != nil && cached.Endpoint != u.authority.id && p.eagerChecks.matches(m) {
			return false
		}
		break
	}
	return isFresh(cached, r.lifetime(object))
}

func mayServeStale(entry diskEntry, r repository, object string, fail failure) bool {
	return entry.file != nil && r.staleIfError > 0 &&
		!hasDirective(entry.meta.CacheControl, "no-cache", "must-revalidate", "proxy-revalidate") &&
		(fail.status == http.StatusTooManyRequests || fail.status >= 500) &&
		time.Since(entry.meta.StoredAt)-r.lifetime(object) <= r.staleIfError
}

func (p *proxy) serveHead(w http.ResponseWriter, req *http.Request, r repository, object string) {
	ctx, cancel := context.WithTimeout(req.Context(), time.Duration(p.FetchTimeout))
	defer cancel()
	budget := p.MaxRedirects
	visited := make(map[string]bool)
	for {
		key := r.objectKey(object)
		if visited[key] {
			p.replyFailure(w, failure{status: http.StatusBadGateway})
			return
		}
		visited[key] = true
		old := p.openFor(r, key)
		var oldMeta *record
		if old.file != nil {
			oldMeta = &old.meta
		}
		if oldMeta != nil && p.usePositive(r, object, *oldMeta) {
			p.metrics.hits.Add(1)
			serveEntry(w, req, object, old, "HIT")
			old.file.Close()
			return
		}
		result := p.resolve(ctx, r, object, http.MethodHead, oldMeta, budget)
		if mayServeStale(old, r, object, result.failure) {
			serveEntry(w, req, object, old, "STALE")
			old.file.Close()
			return
		}
		if old.file != nil {
			old.file.Close()
		}
		if next := result.redirect; next != nil {
			r, object = p.repositories[next.repository], next.path
			budget -= next.hops
			continue
		}
		if result.response == nil {
			p.replyFailure(w, result.failure)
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

func (p *proxy) resolve(ctx context.Context, r repository, object, method string, old *record, budget int) resolved {
	fail := failure{status: http.StatusNotFound}
	m := r.mavenPath(object)
	registered := p.eagerChecks.matches(m)
	for _, u := range r.upstreams {
		if ctx.Err() != nil {
			break
		}
		if len(u.include) != 0 && !matches(u.include, object) || matches(u.exclude, object) {
			continue
		}
		key := u.negativeKey(object)
		if matches(u.absent, object) {
			p.metrics.negativeHits.Add(1)
			continue
		}
		managed := u.authority.base != nil
		now := time.Now()
		miss := p.negative.lookup(key, now, managed)
		if r.byHost && !miss.Until.IsZero() && !u.hasEndpoint(miss.Endpoint) {
			miss = absence{}
		}
		freshMiss := now.Before(miss.Until)
		originOnly := managed && ((!miss.Until.IsZero() && (!freshMiss || registered && miss.Endpoint != u.authority.id)) ||
			(old != nil && old.Source == u.name && m.mutable()))
		if freshMiss && !originOnly {
			p.metrics.negativeHits.Add(1)
			continue
		}
		validators := old
		if method == http.MethodHead {
			validators = nil
		}
		plan := sourcePlan{originOnly: originOnly, verifyMirror: managed && registered, mutable: m.mutable()}
		result := p.resolveUpstream(ctx, u, r.name, object, method, validators, budget, plan)
		if result.response != nil || result.redirect != nil {
			return resolved{result, u.name}
		}
		if result.failure.status == http.StatusNotFound {
			if method == http.MethodGet {
				p.rememberMiss(r, u, object, key, result.endpoint)
			}
		} else {
			if freshMiss && originOnly {
				p.metrics.negativeHits.Add(1)
			} else {
				fail = preferFailure(fail, result.failure)
			}
		}
	}
	if ctx.Err() != nil && fail.status == http.StatusNotFound {
		fail.status = http.StatusGatewayTimeout
	}
	return resolved{upstreamResult: upstreamResult{failure: fail}}
}

type sourcePlan struct {
	originOnly, verifyMirror, mutable bool
}

func (p *proxy) resolveUpstream(ctx context.Context, u *upstream, repo, object, method string, old *record, budget int, plan sourcePlan) upstreamResult {
	release, fail := u.gate.acquire(ctx, time.Duration(p.QueueTimeout))
	if release == nil {
		return upstreamResult{failure: fail}
	}
	failed := failure{status: http.StatusNotFound}
	sources := u.endpoints
	if plan.originOnly {
		sources = []sourceEndpoint{u.authority}
	}
	triedOrigin := false
	for _, source := range sources {
		triedOrigin = triedOrigin || source.id == u.authority.id
		result, stop := p.trySource(ctx, u, source, repo, object, method, old, budget)
		if result.endpoint != "" {
			if plan.verifyMirror && !triedOrigin && result.endpoint != u.authority.id && result.redirect == nil &&
				(plan.mutable || result.failure.status == http.StatusNotFound) {
				check, _ := p.trySource(ctx, u, u.authority, repo, object, method, old, budget)
				if check.endpoint != "" {
					if result.response != nil {
						result.response.Body.Close()
					}
					result = check
				}
			}
			if result.response != nil {
				result.response.Body = &inheritedBody{ReadCloser: result.response.Body, release: release}
			} else {
				release()
			}
			return result
		}
		failed = preferFailure(failed, result.failure)
		if stop || ctx.Err() != nil || result.failure.status == http.StatusTooManyRequests && source.cooldown == &u.gate.cooldown {
			break
		}
	}
	release()
	return upstreamResult{failure: failed}
}

func (p *proxy) trySource(ctx context.Context, u *upstream, source sourceEndpoint, repo, object, method string, old *record, budget int) (upstreamResult, bool) {
	result := p.endpoint(ctx, u, source, repo, object, method, old, budget)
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
		if old != nil && old.Source == u.name && old.Target == result.target &&
			(old.ETag != "" || old.LastModified != "") {
			return result, false
		}
	case http.StatusNotFound, http.StatusGone:
		resp.Body.Close()
		return upstreamResult{endpoint: result.endpoint, failure: failure{status: http.StatusNotFound}}, false
	}
	resp.Body.Close()
	p.log.Warn("upstream response refused", "upstream", u.name, "status", resp.StatusCode)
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
	h.Set("X-Cache", label)
	if r.ETag != "" {
		h.Set("ETag", r.ETag)
	}
	if r.LastModified != "" {
		h.Set("Last-Modified", r.LastModified)
	}
	if label == "STALE" {
		h.Set("Warning", `110 maven-cache-proxy "Response is stale"`)
		h.Set("Cache-Control", "no-cache")
	} else if r.CacheControl != "" {
		h.Set("Cache-Control", r.CacheControl)
	}
}

func serveEntry(w http.ResponseWriter, req *http.Request, object string, entry diskEntry, label string) {
	setHeaders(w, entry.meta, label)
	mod, _ := http.ParseTime(entry.meta.LastModified)
	http.ServeContent(w, req, path.Base(object), mod, io.NewSectionReader(entry.file, headerSize, entry.meta.Length))
}
