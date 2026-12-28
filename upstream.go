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
	cacheKey           string
	sourceID           string
	egressScope        string
	metricName         string
	mavenPaths         []string
	normalCache        normalCachePolicy
	eagerCache         eagerCachePolicy
	staleIfError       time.Duration
	staleIfRateLimited *duration
	immutable          bool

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
	cooldown *sourceCooldown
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
		staleIfRateLimited: options.StaleIfRateLimited,
		allowed:            make(map[string]bool), redirects: make(map[string]bool),
	}
	u.authority = sourceState{id: identity.authorityID, cooldown: &sourceCooldown{}}
	seen := make(map[string]bool)
	for _, mirror := range options.Mirrors {
		if !validHostKey(mirror) || seen[mirror] || roots[mirror] == host {
			return nil, fmt.Errorf("invalid, duplicate or equivalent mirror %q", mirror)
		}
		seen[mirror] = true
		base := httpsHost(mirror)
		u.allowed[origin(base)] = true
		u.mirrors = append(u.mirrors, sourceEndpoint{
			name: mirror, sourceState: sourceState{id: digest(base.String()), cooldown: &sourceCooldown{}},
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

func newGate(size int) *gate { return &gate{slots: make(chan struct{}, size)} }

type failure struct {
	status             int
	until              time.Time
	stale              bool
	cooldownRejections uint64
}

func (g *gate) acquire(ctx context.Context, maxWait time.Duration) func() {
	ctx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	select {
	case g.slots <- struct{}{}:
		release := func() { <-g.slots }
		if ctx.Err() != nil {
			release()
			return nil
		}
		return release
	case <-ctx.Done():
		return nil
	}
}

func retryDeadline(s string, now time.Time, upstreamWait, defaultCooldown time.Duration) time.Time {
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
			return now.Add(max(time.Duration(seconds)*time.Second, defaultCooldown))
		}
		if date, err := http.ParseTime(s); err == nil {
			return maxDeadline(now.Add(defaultCooldown), date)
		}
	}
	return now.Add(max(upstreamWait, defaultCooldown))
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
	redirectRecord record
	target         string
	endpoint       string
	failure        failure
}

func (s *upstreamClient) endpoint(ctx context.Context, object originObject, source sourceEndpoint, method string, old *record, budget int, probe bool) upstreamResult {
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
			reason := ""
			switch {
			case err != nil:
				reason = "invalid_location"
			case hops == budget:
				reason = "redirect_limit"
			case !validRedirect(&target, next):
				reason = "invalid_target"
			}
			if reason != "" {
				logResolution(ctx, resolutionStep{Event: "redirect_refused", Origin: dest, Status: resp.StatusCode, Reason: reason})
				s.log.Warn("redirect refused", "upstream", u.metricName, "origin", dest, "status", resp.StatusCode, "hops", hops+1)
				return upstreamResult{failure: failure{status: http.StatusBadGateway}}
			}
			to := origin(next)
			fields := []any{"upstream", u.metricName, "from_origin", dest, "origin", to, "status", resp.StatusCode, "hops", hops + 1}
			if route, matched := s.routedRedirect(object, &target, next); matched {
				if route == nil {
					logResolution(ctx, resolutionStep{Event: "redirect_refused", Origin: dest, ToOrigin: to, Status: resp.StatusCode, Reason: "resolver_policy"})
					s.log.Warn("redirect URL refused by origin resolver", fields...)
					return upstreamResult{failure: failure{status: http.StatusBadGateway}}
				}
				logResolution(ctx, resolutionStep{Event: "redirect", Origin: dest, ToOrigin: to, Status: resp.StatusCode, Route: "origin"})
				if dest != to {
					s.log.Info("upstream redirect accepted", append(fields, "route", "origin")...)
				}
				route.hops = hops + 1
				s.metrics.redirects.Add(1)
				s.metrics.routedRedirects.Add(1)
				result := upstreamResult{redirect: route}
				if hops == 0 && object.exactURL == nil && route.exactURL == nil {
					result.redirectRecord = redirectRecordFor(resp, next, u.sourceID, source.id, u.lifetime(object.mavenPath(), false))
				}
				return result
			}
			if !u.allowed[to] {
				logResolution(ctx, resolutionStep{Event: "redirect_refused", Origin: dest, ToOrigin: to, Status: resp.StatusCode, Reason: "origin_not_allowed"})
				s.log.Warn("redirect origin is not allowed", fields...)
				return upstreamResult{failure: failure{status: http.StatusBadGateway}}
			}
			if probe {
				logResolution(ctx, resolutionStep{Event: "redirect", Origin: dest, ToOrigin: to,
					Status: resp.StatusCode, Route: "direct", Outcome: "not_followed", Reason: "head_probe"})
				return upstreamResult{}
			}
			if dest != to {
				s.log.Info("upstream redirect accepted", append(fields, "route", "direct")...)
			}
			logResolution(ctx, resolutionStep{Event: "redirect", Origin: dest, ToOrigin: to, Status: resp.StatusCode, Route: "direct"})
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

func (s *upstreamClient) cooldownScope(dest string) string {
	if host := s.hostNames[dest]; host.resolver != nil {
		return digest(host.resolver.authority.id)
	}
	return digest(dest)
}

func (s *upstreamClient) storeCooldown(ctx context.Context, dest string, window cooldownWindow) {
	if s.shared == nil {
		return
	}
	if err := s.shared.extendCooldown(ctx, s.cooldownScope(dest), window); err != nil {
		s.metrics.s3Failures.Add(1)
		s.log.Warn("shared upstream cooldown update failed", "origin", dest, "error", err)
	}
}

func (s *upstreamClient) rejectCooldown(ctx context.Context, source *sourceCooldown, dest, method string) failure {
	now := time.Now()
	requested := dest
	if blockedBy := source.blockedBy(now); blockedBy != "" {
		dest = blockedBy
	}
	window, rejected, extended := s.destinations[dest].reject(now, s.defaultCooldown)
	if rejected == 0 {
		return failure{}
	}
	until := window.deadline()
	source.block(dest, until)
	if extended {
		s.log.Info("upstream circuit breaker extended", "origin", dest, "backoff_seconds", window.Backoff.Seconds(), "resume_at", until)
		s.storeCooldown(ctx, dest, window)
	}
	logResolution(ctx, resolutionStep{Event: "upstream_not_sent", Method: method, Origin: requested, BlockedBy: dest, Reason: "cooldown", Rejections: rejected})
	return failure{status: http.StatusTooManyRequests, until: until, cooldownRejections: rejected}
}

func (s *upstreamClient) request(ctx context.Context, u, egress *originResolver, source *sourceCooldown, target *url.URL, method, key string, old *record) (*http.Response, failure) {
	dest := origin(target)
	if fail := s.rejectCooldown(ctx, source, dest, method); fail.status != 0 {
		return nil, fail
	}
	g := s.destinations[dest]
	if s.shared != nil {
		window, err := s.shared.loadCooldown(ctx, s.cooldownScope(dest))
		if err != nil {
			s.metrics.s3Failures.Add(1)
			s.log.Warn("shared upstream cooldown lookup failed", "origin", dest, "error", err)
			return nil, storageUnavailable
		}
		g.pause(time.Now(), window)
		if fail := s.rejectCooldown(ctx, source, dest, method); fail.status != 0 {
			return nil, fail
		}
	}
	release := g.acquire(ctx, s.queueTimeout)
	if release == nil {
		if fail := s.rejectCooldown(ctx, source, dest, method); fail.status != 0 {
			return nil, fail
		}
		reason := "queue_timeout"
		if ctx.Err() != nil {
			reason = "context_done"
		}
		logResolution(ctx, resolutionStep{Event: "upstream_not_sent", Method: method, Origin: dest, Reason: reason})
		return nil, failure{status: http.StatusServiceUnavailable}
	}
	for i, transport := range egress.transports {
		if fail := s.rejectCooldown(ctx, source, dest, method); fail.status != 0 {
			release()
			return nil, fail
		}
		if ctx.Err() != nil {
			logResolution(ctx, resolutionStep{Event: "upstream_not_sent", Method: method, Origin: dest, Reason: "context_done"})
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
			logResolution(ctx, resolutionStep{Event: "upstream_not_sent", Method: method, Origin: dest, Reason: "invalid_request"})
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
			writeCompleted := sent.Load() != nil
			reason := "transport_error"
			if isTimeout(err) {
				reason = "transport_timeout"
			}
			logResolution(ctx, resolutionStep{Event: "upstream_transport_error", Method: method, Origin: dest, Reason: reason, WriteCompleted: &writeCompleted})
			s.log.Warn("upstream transport failed", "upstream", u.metricName, "origin", dest,
				"egress_index", i, "error_type", fmt.Sprintf("%T", err), "timeout", isTimeout(err))
			continue
		}
		u.stats.responses[dest].add(resp.StatusCode)
		logResolution(ctx, resolutionStep{Event: "upstream_response", Method: method, Origin: dest, Status: resp.StatusCode})
		if resp.StatusCode == http.StatusTooManyRequests {
			now := time.Now()
			var upstreamWait time.Duration
			if start := sent.Load(); start != nil && start.Before(now) {
				upstreamWait = now.Sub(*start)
			}
			until := retryDeadline(resp.Header.Get("Retry-After"), now, upstreamWait, s.defaultCooldown)
			window, opened := g.pause(now, cooldownWindow{OpenedAt: now, MinUntil: until})
			until = window.deadline()
			source.block(dest, until)
			s.metrics.rateLimited.Add(1)
			msg := "upstream rate limited"
			if opened {
				msg = "upstream circuit breaker opened"
			}
			s.log.Warn(msg, "upstream", u.stats.name, "origin", dest, "status", resp.StatusCode,
				"circuit_breaker_opened", opened, "upstream_wait_ms", upstreamWait.Milliseconds(), "resume_at", until)
			resp.Body.Close()
			release()
			s.storeCooldown(ctx, dest, window)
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
