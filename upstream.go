package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type upstream struct {
	name          string
	endpoints     []sourceEndpoint
	allowed       map[string]bool
	transports    []*http.Transport
	user          string
	password      string
	bearer        string
	include       []*regexp.Regexp
	exclude       []*regexp.Regexp
	absent        []*regexp.Regexp
	negative      negativePolicy
	negativeScope string
	gate          *gate
	authority     sourceEndpoint
	immutable     bool
}

type sourceEndpoint struct {
	base     *url.URL
	cooldown *cooldown
	id       string
}

func (u *upstream) hasEndpoint(id string) bool {
	for _, source := range u.endpoints {
		if source.id == id {
			return true
		}
	}
	return false
}

func (s sourceEndpoint) objectURL(path string) url.URL {
	target := *s.base
	target.Path = strings.TrimRight(target.Path, "/") + "/" + path
	target.RawPath = ""
	return target
}

func parseUpstream(c config, name string, uc upstreamConfig) (*upstream, error) {
	u := &upstream{
		name: name, user: uc.Username, allowed: make(map[string]bool),
		negative: newNegativePolicy(uc), immutable: uc.ImmutableReleases,
	}
	limit := uc.Concurrency
	if limit == 0 {
		limit = c.OriginConcurrent
	}
	u.gate = newGate(limit)
	if (uc.Username == "") != (uc.PasswordEnv == "") || uc.BearerTokenEnv != "" && uc.Username != "" ||
		strings.ContainsAny(uc.Username, ":\r\n") {
		return nil, errors.New("configure either username/password_env or bearer_token_env")
	}
	endpoints, err := uc.orderedSourceURLs()
	if err != nil {
		return nil, err
	}
	scope, err := json.Marshal(uc.cacheScopeConfig())
	if err != nil {
		return nil, err
	}
	if uc.host != "" {
		u.negativeScope = digest("host-v1\x00" + uc.host)
	} else {
		u.negativeScope = digest("v1\x00" + name + "\x00" + string(scope))
	}
	if u.password, err = secret(uc.PasswordEnv); err != nil {
		return nil, err
	}
	if u.bearer, err = secret(uc.BearerTokenEnv); err != nil {
		return nil, err
	}
	fetchURLs := make(map[urlMountKey]bool, len(endpoints))
	for _, source := range endpoints {
		base, err := endpoint(source.URL, false)
		if err != nil {
			return nil, err
		}
		fetchURLs[mountKey(base)] = true
		pause := &u.gate.cooldown
		if uc.SourceURLs != nil {
			pause = &cooldown{}
		}
		entry := sourceEndpoint{base: base, cooldown: pause, id: digest(base.String())}
		if source.Origin {
			if u.authority.base != nil {
				return nil, errors.New("only one source URL can be marked origin")
			}
			u.authority = entry
		}
		u.endpoints = append(u.endpoints, entry)
		u.allowed[origin(base)] = true
	}
	aliases := make(map[urlMountKey]bool)
	for _, source := range endpoints {
		for _, raw := range source.Aliases {
			key, err := makeMountKey(raw)
			if err != nil {
				return nil, fmt.Errorf("source URL alias: %w", err)
			}
			if fetchURLs[key] || aliases[key] {
				return nil, fmt.Errorf("duplicate source URL alias %q", raw)
			}
			aliases[key] = true
		}
	}
	for _, raw := range uc.RedirectOrigins {
		target, err := endpoint(raw, true)
		if err != nil {
			return nil, err
		}
		u.allowed[origin(target)] = true
	}
	for _, set := range []struct {
		src []string
		dst *[]*regexp.Regexp
	}{{uc.Include, &u.include}, {uc.Exclude, &u.exclude}, {uc.KnownAbsent, &u.absent}} {
		for _, v := range set.src {
			re, err := regexp.Compile(v)
			if err != nil {
				return nil, err
			}
			*set.dst = append(*set.dst, re)
		}
	}
	var tlsConfig *tls.Config
	if uc.CAFile != "" {
		pem, err := os.ReadFile(uc.CAFile)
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

	proxies := uc.Proxies
	if len(proxies) == 0 {
		proxies = []string{"direct"}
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
				p, err = secret(k)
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
			MaxConnsPerHost: min(limit, c.OriginConcurrent), MaxIdleConnsPerHost: min(limit, c.OriginConcurrent),
			MaxIdleConns: 32, IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: time.Duration(c.ConnectTimeout),
			ResponseHeaderTimeout: time.Duration(c.HeaderTimeout), MaxResponseHeaderBytes: 64 << 10,
		})
	}
	return u, nil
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

func (c *cooldown) pause(until time.Time) {
	c.mu.Lock()
	if until.After(c.until) {
		c.until = until
	}
	c.mu.Unlock()
}

type failure struct {
	status int
	until  time.Time
}

func (g *gate) acquire(ctx context.Context, maxWait time.Duration) (func(), failure) {
	if until := g.deadline(); until.After(time.Now()) {
		return nil, failure{http.StatusTooManyRequests, until}
	}
	ctx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	select {
	case g.slots <- struct{}{}:
		release := func() { <-g.slots }
		if until := g.deadline(); until.After(time.Now()) {
			release()
			return nil, failure{http.StatusTooManyRequests, until}
		}
		if ctx.Err() != nil {
			release()
			return nil, failure{status: http.StatusServiceUnavailable}
		}
		return release, failure{}
	case <-ctx.Done():
		if until := g.deadline(); until.After(time.Now()) {
			return nil, failure{http.StatusTooManyRequests, until}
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

type upstreamSet struct {
	config
	origins        map[string]*gate
	repositoryURLs repositoryURLs
	log            *slog.Logger
	metrics        *metrics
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
	response *http.Response
	redirect *redirectedObject
	target   string
	endpoint string
	failure  failure
}

func (s *upstreamSet) endpoint(ctx context.Context, u *upstream, source sourceEndpoint, repo, path, method string, old *record, budget int) upstreamResult {
	target := source.objectURL(path)
	initialOrigin := origin(source.base)
	for hops := 0; hops <= budget; hops++ {
		dest := origin(&target)
		key := digest(target.String())
		resp, fail := s.request(ctx, u, source.cooldown, &target, method, initialOrigin, key, old)
		if resp == nil {
			return upstreamResult{failure: fail}
		}
		switch resp.StatusCode {
		case 301, 302, 303, 307, 308:
			next, err := resp.Location()
			resp.Body.Close()
			if err != nil || hops == budget || !httpURL(next) || next.User != nil ||
				target.Scheme == "https" && next.Scheme != "https" {
				s.log.Warn("redirect refused", "upstream", u.name, "origin", dest, "hops", hops)
				return upstreamResult{failure: failure{status: http.StatusBadGateway}}
			}
			if route, matched := s.repositoryURLs.lookup(next); matched {
				if route == nil {
					s.log.Warn("redirect URL refused by repository resolver", "upstream", u.name, "origin", origin(next))
					return upstreamResult{failure: failure{status: http.StatusBadGateway}}
				}
				if route.repository != repo || route.path != path {
					route.hops = hops + 1
					s.metrics.redirects.Add(1)
					s.metrics.routedRedirects.Add(1)
					return upstreamResult{redirect: route}
				}
				if route.aliasOnly {
					s.log.Warn("redirect to alias for the same repository object refused", "upstream", u.name, "origin", origin(next))
					return upstreamResult{failure: failure{status: http.StatusBadGateway}}
				}
			}
			if !u.allowed[origin(next)] {
				s.log.Warn("redirect origin is not allowed", "upstream", u.name, "origin", origin(next))
				return upstreamResult{failure: failure{status: http.StatusBadGateway}}
			}
			next.Fragment = ""
			target = *next
			s.metrics.redirects.Add(1)
		default:
			endpoint := source.id
			if source.id != u.authority.id && u.authority.base != nil && target.RawPath == "" &&
				target.RawQuery == "" && !target.ForceQuery {
				authority := u.authority.objectURL(path)
				if dest == origin(&authority) && target.Path == authority.Path {
					endpoint = u.authority.id
				}
			}
			return upstreamResult{response: resp, target: key, endpoint: endpoint}
		}
	}
	return upstreamResult{failure: failure{status: http.StatusBadGateway}}
}

func (s *upstreamSet) request(ctx context.Context, u *upstream, source *cooldown, target *url.URL, method, initialOrigin, key string, old *record) (*http.Response, failure) {
	if until := source.deadline(); until.After(time.Now()) {
		return nil, failure{http.StatusTooManyRequests, until}
	}
	dest := origin(target)
	g := s.origins[dest]
	release, fail := g.acquire(ctx, time.Duration(s.QueueTimeout))
	if release == nil {
		if fail.status == http.StatusTooManyRequests {
			source.pause(fail.until)
		}
		return nil, fail
	}
	for i, transport := range u.transports {
		if until := maxDeadline(source.deadline(), g.deadline()); until.After(time.Now()) {
			release()
			return nil, failure{http.StatusTooManyRequests, until}
		}
		if ctx.Err() != nil {
			break
		}
		req, err := http.NewRequestWithContext(ctx, method, target.String(), nil)
		if err != nil {
			break
		}
		req.Header.Set("User-Agent", "maven-cache-proxy/1")
		req.Header.Set("Accept-Encoding", "identity")
		if dest == initialOrigin {
			if u.bearer != "" {
				req.Header.Set("Authorization", "Bearer "+u.bearer)
			} else if u.user != "" {
				req.SetBasicAuth(u.user, u.password)
			}
		}
		if old != nil && old.Source == u.name && old.Target == key {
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
			s.log.Warn("upstream transport failed", "upstream", u.name, "origin", dest,
				"egress_index", i, "error_type", fmt.Sprintf("%T", err), "timeout", isTimeout(err))
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			until := retryDeadline(resp.Header.Get("Retry-After"), time.Now(), time.Duration(s.DefaultCooldown))
			g.pause(until)
			source.pause(until)
			s.metrics.rateLimited.Add(1)
			s.log.Warn("upstream rate limited", "upstream", u.name, "origin", dest, "resume_at", until)
			resp.Body.Close()
			release()
			return nil, failure{http.StatusTooManyRequests, until}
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

type metrics struct {
	requests, hits, fills, joined, negativeHits, upstreamRequests, redirects, routedRedirects, rateLimited, failures atomic.Uint64
	negativeExtended, negativeDurable, negativeExpired, negativeEvicted                                              atomic.Uint64
}

func (m *metrics) serve(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, v := range []struct {
		name  string
		count *atomic.Uint64
	}{
		{"requests", &m.requests}, {"hits", &m.hits}, {"fills", &m.fills},
		{"joined", &m.joined}, {"negative_hits", &m.negativeHits}, {"upstream_requests", &m.upstreamRequests},
		{"negative_extended", &m.negativeExtended}, {"negative_durable", &m.negativeDurable},
		{"negative_expired", &m.negativeExpired},
		{"negative_evicted", &m.negativeEvicted}, {"redirects", &m.redirects}, {"routed_redirects", &m.routedRedirects}, {"upstream_429", &m.rateLimited}, {"failures", &m.failures},
	} {
		fmt.Fprintf(w, "maven_proxy_%s_total %d\n", v.name, v.count.Load())
	}
}
