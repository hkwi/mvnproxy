package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type originResolver struct {
	cacheKey     string
	sourceID     string
	egressScope  string
	metricName   string
	mavenPaths   []string
	normalCache  normalCachePolicy
	eagerCache   eagerCachePolicy
	staleIfError time.Duration
	immutable    bool

	authority  sourceState
	mirrors    []sourceEndpoint
	allowed    map[string]bool
	redirects  map[string]bool
	transports []*http.Transport
	include    []*regexp.Regexp
	exclude    []*regexp.Regexp
	absent     []*regexp.Regexp
	stats      *upstreamStats
}

type sourceState struct {
	id       string
	cooldown *cooldown
}

type sourceEndpoint struct {
	name string
	sourceState
}

func (h originHost) authorityEndpoint() sourceEndpoint {
	return sourceEndpoint{name: h.name, sourceState: h.resolver.authority}
}

func (u *originResolver) hasEndpoint(id string) bool {
	if id == u.authority.id {
		return true
	}
	for _, source := range u.mirrors {
		if source.id == id {
			return true
		}
	}
	return false
}

func (s sourceEndpoint) objectURL(path string) url.URL {
	return url.URL{Scheme: "https", Host: s.name, Path: "/" + path}
}

func buildOrigin(c serverConfig, host string, options hostConfig, roots map[string]string, identity originIdentity) (*originResolver, error) {
	normal, err := options.NormalCache.compile()
	if err != nil {
		return nil, err
	}
	paths, err := options.mavenPrefixes()
	if err != nil {
		return nil, err
	}
	u := &originResolver{
		cacheKey: identity.cacheKey, sourceID: identity.sourceID,
		mavenPaths: paths, immutable: options.ImmutableReleases,
		normalCache: normal, eagerCache: options.EagerCache.compile(), staleIfError: ttl(options.StaleIfError, 24*time.Hour),
		allowed: make(map[string]bool), redirects: make(map[string]bool),
	}
	u.authority = sourceState{id: identity.authorityID, cooldown: &cooldown{}}
	seen := make(map[string]bool)
	for _, mirror := range options.Mirrors {
		if !validHostKey(mirror) || seen[mirror] || roots[mirror] == host {
			return nil, fmt.Errorf("invalid, duplicate or equivalent mirror %q", mirror)
		}
		seen[mirror] = true
		base := httpsHost(mirror)
		u.allowed[origin(base)] = true
		u.mirrors = append(u.mirrors, sourceEndpoint{
			name: mirror, sourceState: sourceState{id: digest(base.String()), cooldown: &cooldown{}},
		})
	}
	for _, raw := range options.RedirectOrigins {
		target, err := parseRedirectOrigin(raw)
		if err != nil {
			return nil, err
		}
		u.redirects[origin(target)] = true
	}
	for _, set := range []struct {
		src []string
		dst *[]*regexp.Regexp
	}{{options.Include, &u.include}, {options.Exclude, &u.exclude}, {options.KnownAbsent, &u.absent}} {
		for _, v := range set.src {
			re, err := regexp.Compile(v)
			if err != nil {
				return nil, err
			}
			*set.dst = append(*set.dst, re)
		}
	}
	var tlsConfig *tls.Config
	if options.CAFile != "" {
		pem, err := os.ReadFile(options.CAFile)
		if err != nil {
			return nil, err
		}
		roots, err := x509.SystemCertPool()
		if err != nil {
			return nil, err
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, errors.New("ca_file contains no certificates")
		}
		tlsConfig = &tls.Config{RootCAs: roots}
	}

	proxies := options.Proxies
	if len(proxies) == 0 {
		proxies = []string{"direct"}
	}
	if options.CAFile != "" || len(proxies) != 1 || proxies[0] != "direct" {
		u.egressScope = digest(options.CAFile + "\x00" + strings.Join(proxies, "\x00"))
	}
	for _, raw := range proxies {
		var proxy func(*http.Request) (*url.URL, error)
		switch raw {
		case "direct":
		case "env":
			proxy = http.ProxyFromEnvironment
		default:
			p := raw
			if k, ok := strings.CutPrefix(raw, "env:"); ok {
				if k == "" {
					return nil, errors.New("empty proxy environment variable name")
				}
				p, err = secretEnv("proxies", k)
				if err != nil {
					return nil, err
				}
			}
			parsed, err := url.Parse(p)
			if err != nil || !httpURL(parsed) || parsed.RawQuery != "" ||
				parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
				return nil, errors.New("expected proxy URL, direct, env or env:VARIABLE")
			}
			proxy = http.ProxyURL(parsed)
		}
		u.transports = append(u.transports, &http.Transport{
			Proxy: proxy, TLSClientConfig: tlsConfig, DisableCompression: true, ForceAttemptHTTP2: true,
			DialContext:     (&net.Dialer{Timeout: time.Duration(c.ConnectTimeout), KeepAlive: 30 * time.Second}).DialContext,
			MaxConnsPerHost: c.OriginTCPConns, MaxIdleConnsPerHost: c.OriginTCPConns,
			MaxIdleConns: 32, IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: time.Duration(c.ConnectTimeout),
			ResponseHeaderTimeout: time.Duration(c.HeaderTimeout), MaxResponseHeaderBytes: 64 << 10,
		})
	}
	return u, nil
}

func (u *originResolver) includes(object string) bool {
	return (len(u.include) == 0 || matches(u.include, object)) && !matches(u.exclude, object)
}

func matches(res []*regexp.Regexp, p string) bool {
	for _, re := range res {
		if re.MatchString(p) {
			return true
		}
	}
	return false
}

type gate struct {
	slots chan struct{}
	cooldown
}

type cooldown struct {
	mu    sync.Mutex
	until time.Time
}

func newGate(size int) *gate { return &gate{slots: make(chan struct{}, size)} }

func (c *cooldown) deadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.until
}

func (c *cooldown) pause(until time.Time) (opened bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if until.After(c.until) {
		now := time.Now()
		opened = !c.until.After(now) && until.After(now)
		c.until = until
	}
	return opened
}

type failure struct {
	status int
	until  time.Time
	stale  bool
}

func (g *gate) acquire(ctx context.Context, maxWait time.Duration) (func(), failure) {
	if until := g.deadline(); until.After(time.Now()) {
		return nil, failure{status: http.StatusTooManyRequests, until: until}
	}
	ctx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	select {
	case g.slots <- struct{}{}:
		release := func() { <-g.slots }
		if until := g.deadline(); until.After(time.Now()) {
			release()
			return nil, failure{status: http.StatusTooManyRequests, until: until}
		}
		if ctx.Err() != nil {
			release()
			return nil, failure{status: http.StatusServiceUnavailable}
		}
		return release, failure{}
	case <-ctx.Done():
		if until := g.deadline(); until.After(time.Now()) {
			return nil, failure{status: http.StatusTooManyRequests, until: until}
		}
		return nil, failure{status: http.StatusServiceUnavailable}
	}
}

func retryDeadline(s string, now time.Time, fallback time.Duration) time.Time {
	s = strings.TrimSpace(s)
	if s != "" {
		digits := true
		for _, c := range s {
			digits = digits && c >= '0' && c <= '9'
		}
		if digits {
			seconds, err := strconv.ParseUint(s, 10, 64)
			if err != nil || seconds > uint64((1<<63-1)/time.Second) {
				return now.Add(time.Duration(1<<63 - 1))
			}
			return now.Add(time.Duration(seconds) * time.Second)
		}
		if date, err := http.ParseTime(s); err == nil {
			if date.Before(now) {
				return now
			}
			return date
		}
	}
	return now.Add(fallback)
}

type upstreamClient struct {
	queueTimeout    time.Duration
	defaultCooldown time.Duration
	destinations    map[string]*gate
	hostNames       originNames
	log             *slog.Logger
	metrics         *metrics
	shared          *s3Cache
}

type inheritedBody struct {
	io.ReadCloser
	release func()
	once    sync.Once
}

func (b *inheritedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)
	return err
}

type upstreamResult struct {
	response       *http.Response
	cached         diskEntry
	cachedMiss     bool
	mustRevalidate bool
	checkedAt      time.Time
	redirect       *redirectedObject
	target         string
	endpoint       string
	failure        failure
}

func (s *upstreamClient) endpoint(ctx context.Context, object originObject, source sourceEndpoint, method string, old *record, budget int) upstreamResult {
	u := object.host.resolver
	target := source.objectURL(object.path)
	if object.exactURL != nil {
		target = *object.exactURL
	}
	for hops := 0; hops <= budget; hops++ {
		dest := origin(&target)
		key := digest(target.String())
		resp, fail := s.request(ctx, u, object.egress(), source.cooldown, &target, method, key, old)
		if resp == nil {
			return upstreamResult{failure: fail}
		}
		switch resp.StatusCode {
		case 301, 302, 303, 307, 308:
			next, err := resp.Location()
			resp.Body.Close()
			if err != nil || hops == budget || !httpURL(next) || next.User != nil ||
				target.Scheme == "https" && next.Scheme != "https" {
				s.log.Warn("redirect refused", "upstream", u.metricName, "origin", dest, "status", resp.StatusCode, "hops", hops+1)
				return upstreamResult{failure: failure{status: http.StatusBadGateway}}
			}
			to := origin(next)
			fields := []any{"upstream", u.metricName, "from_origin", dest, "origin", to, "status", resp.StatusCode, "hops", hops + 1}
			policy := object.redirectPolicy(to)
			if policy == nil && object.exactURL != nil && dest == to {
				policy = u
			}
			if route, matched := s.hostNames.redirect(next, policy); matched {
				if route == nil {
					s.log.Warn("redirect URL refused by origin resolver", fields...)
					return upstreamResult{failure: failure{status: http.StatusBadGateway}}
				}
				if route.host.resolver != u || route.path != object.path || route.exactURL != nil || object.exactURL != nil {
					if dest != to {
						s.log.Info("upstream redirect accepted", append(fields, "route", "origin")...)
					}
					route.hops = hops + 1
					s.metrics.redirects.Add(1)
					s.metrics.routedRedirects.Add(1)
					return upstreamResult{redirect: route}
				}
				if current := s.hostNames[dest]; current.resolver == u && current.name != route.host.name {
					s.log.Warn("redirect to alias for the same cached object refused", fields...)
					return upstreamResult{failure: failure{status: http.StatusBadGateway}}
				}
			}
			if !u.allowed[to] {
				s.log.Warn("redirect origin is not allowed", fields...)
				return upstreamResult{failure: failure{status: http.StatusBadGateway}}
			}
			if dest != to {
				s.log.Info("upstream redirect accepted", append(fields, "route", "direct")...)
			}
			next.Fragment, next.RawFragment = "", ""
			target = *next
			s.metrics.redirects.Add(1)
		default:
			endpoint := source.id
			if s.hostNames[dest].resolver == u && target.Path == "/"+object.path &&
				target.RawPath == "" && target.RawQuery == "" && !target.ForceQuery {
				endpoint = u.authority.id
			}
			return upstreamResult{response: resp, target: key, endpoint: endpoint}
		}
	}
	return upstreamResult{failure: failure{status: http.StatusBadGateway}}
}

func (s *upstreamClient) request(ctx context.Context, u, egress *originResolver, source *cooldown, target *url.URL, method, key string, old *record) (*http.Response, failure) {
	if until := source.deadline(); until.After(time.Now()) {
		return nil, failure{status: http.StatusTooManyRequests, until: until}
	}
	dest := origin(target)
	g := s.destinations[dest]
	var scope string
	if s.shared != nil {
		identity := dest
		if host := s.hostNames[dest]; host.resolver != nil {
			identity = host.resolver.authority.id
		}
		scope = digest(identity)
		if !g.deadline().After(time.Now()) {
			until, err := s.shared.cooldownUntil(ctx, scope)
			if err != nil {
				s.metrics.s3Failures.Add(1)
				s.log.Warn("shared upstream cooldown lookup failed", "origin", dest, "error", err)
				return nil, storageUnavailable
			}
			g.pause(until)
		}
	}
	release, fail := g.acquire(ctx, s.queueTimeout)
	if release == nil {
		if fail.status == http.StatusTooManyRequests {
			source.pause(fail.until)
		}
		return nil, fail
	}
	for i, transport := range egress.transports {
		if until := maxDeadline(source.deadline(), g.deadline()); until.After(time.Now()) {
			release()
			return nil, failure{status: http.StatusTooManyRequests, until: until}
		}
		if ctx.Err() != nil {
			break
		}
		var sent atomic.Pointer[time.Time]
		requestCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				if info.Err == nil {
					now := time.Now()
					sent.Store(&now)
				}
			},
		})
		req, err := http.NewRequestWithContext(requestCtx, method, target.String(), nil)
		if err != nil {
			break
		}
		req.Header.Set("User-Agent", "maven-cache-proxy/1")
		req.Header.Set("Accept-Encoding", "identity")
		if old != nil && old.Source == u.sourceID && old.Target == key {
			if old.ETag != "" {
				req.Header.Set("If-None-Match", old.ETag)
			}
			if old.LastModified != "" {
				req.Header.Set("If-Modified-Since", old.LastModified)
			}
		}
		s.metrics.upstreamRequests.Add(1)
		resp, err := transport.RoundTrip(req)
		if err != nil {
			s.log.Warn("upstream transport failed", "upstream", u.metricName, "origin", dest,
				"egress_index", i, "error_type", fmt.Sprintf("%T", err), "timeout", isTimeout(err))
			continue
		}
		u.stats.responses[dest].add(resp.StatusCode)
		if resp.StatusCode == http.StatusTooManyRequests {
			now := time.Now()
			var upstreamWait time.Duration
			if start := sent.Load(); start != nil && start.Before(now) {
				upstreamWait = now.Sub(*start)
			}
			fallback := upstreamWait
			if fallback == 0 {
				fallback = s.defaultCooldown
			}
			until := retryDeadline(resp.Header.Get("Retry-After"), now, fallback)
			opened := g.pause(until)
			source.pause(until)
			s.metrics.rateLimited.Add(1)
			msg := "upstream rate limited"
			if opened {
				msg = "upstream circuit breaker opened"
			}
			s.log.Warn(msg, "upstream", u.stats.name, "origin", dest, "status", resp.StatusCode,
				"circuit_breaker_opened", opened, "upstream_wait_ms", upstreamWait.Milliseconds(), "resume_at", g.deadline())
			resp.Body.Close()
			release()
			if s.shared != nil && until.After(now) {
				if err := s.shared.extendCooldown(ctx, scope, until); err != nil {
					s.metrics.s3Failures.Add(1)
					s.log.Warn("shared upstream cooldown update failed", "origin", dest, "error", err)
				}
			}
			return nil, failure{status: http.StatusTooManyRequests, until: until}
		}
		resp.Body = &inheritedBody{ReadCloser: resp.Body, release: release}
		return resp, failure{}
	}
	release()
	return nil, failure{status: http.StatusBadGateway}
}

func isTimeout(err error) bool {
	var te net.Error
	return errors.As(err, &te) && te.Timeout()
}

func maxDeadline(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
