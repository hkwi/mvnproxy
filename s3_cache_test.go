package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeObject struct {
	etag string
	body []byte
}

type fakeS3 struct {
	mu              sync.Mutex
	data            map[string]fakeObject
	sequence        int
	outage          bool
	outageBody      bool
	dropBody        bool
	changeAfterDrop bool
	dropPutReply    bool
	failPut         bool
	bodyDroppedAt   int64
	resumeFrom      int64
	lastPutAttempts int
}

func s3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
}

func (s *fakeS3) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !strings.HasPrefix(r.URL.Path, "/cache-bucket/") {
		s3Error(w, 404, "NoSuchBucket")
		return
	}
	if s.outage {
		s3Error(w, 503, "ServiceUnavailable")
		return
	}
	if r.Header.Get("Authorization") == "" {
		s3Error(w, 403, "AccessDenied")
		return
	}
	old, exists := s.data[r.URL.Path]
	switch r.Method {
	case http.MethodPut:
		s.lastPutAttempts++
		match, none := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
		if (match != "" && (!exists || old.etag != match)) || (none == "*" && exists) {
			s3Error(w, 412, "PreconditionFailed")
			return
		}
		if match == "" && none != "*" {
			s3Error(w, 400, "MissingPrecondition")
			return
		}
		if s.failPut {
			s.failPut = false
			s3Error(w, 503, "ServiceUnavailable")
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			s3Error(w, 400, "IncompleteBody")
			return
		}
		s.sequence++
		etag := strconv.Quote(fmt.Sprint(s.sequence))
		s.data[r.URL.Path] = fakeObject{etag, data}
		if s.dropPutReply {
			s.dropPutReply = false
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		w.Header().Set("ETag", etag)
	case http.MethodGet:
		if !exists {
			s3Error(w, 404, "NoSuchKey")
			return
		}
		var lo, hi int64
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &lo, &hi); err != nil ||
			lo < 0 || hi < lo || hi >= int64(len(old.body)) {
			s3Error(w, 416, "InvalidRange")
			return
		}
		if (lo != 0 || r.Header.Get("If-Match") != "") && r.Header.Get("If-Match") != old.etag {
			s3Error(w, 412, "PreconditionFailed")
			return
		}
		if s.outageBody && lo >= headerSize {
			s3Error(w, 503, "ServiceUnavailable")
			return
		}
		w.Header().Set("ETag", old.etag)
		w.Header().Set("Content-Length", strconv.FormatInt(hi-lo+1, 10))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", lo, hi, len(old.body)))
		w.WriteHeader(http.StatusPartialContent)
		if s.dropBody && lo == headerSize && hi > lo+173 {
			w.Write(old.body[lo : lo+173])
			w.(http.Flusher).Flush()
			s.dropBody = false
			s.bodyDroppedAt = lo + 173
			if s.changeAfterDrop {
				s.sequence++
				s.data[r.URL.Path] = fakeObject{strconv.Quote(fmt.Sprint(s.sequence)), old.body}
			}
			return
		}
		if s.bodyDroppedAt > 0 && s.resumeFrom == 0 && lo >= headerSize {
			s.resumeFrom = lo
		}
		w.Write(old.body[lo : hi+1])
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func testS3(t *testing.T) (*fakeS3, *s3CacheConfig) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	state := &fakeS3{data: make(map[string]fakeObject)}
	server := httptest.NewServer(http.HandlerFunc(state.serve))
	t.Cleanup(server.Close)
	return state, &s3CacheConfig{Endpoint: server.URL, Bucket: "cache-bucket", Prefix: "test",
		ReadTimeout: duration(2 * time.Second), WriteTimeout: duration(4 * time.Second)}
}

func TestS3CacheSharedHitsAndResume(t *testing.T) {
	s3, opts := testS3(t)
	payload := bytes.Repeat([]byte("synthetic Maven content\x00"), 110000)
	var requests atomic.Int64
	upstream := remote(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path == "/missing.jar" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.Header().Set("ETag", `"upstream-tag"`)
		w.Write(payload)
	})
	a := testConfig(t, upstream)
	a.S3Cache = opts
	p, first, firstClient := launch(t, a)
	body(t, request(t, firstClient, "GET", first+route+object, nil), 200)
	body(t, request(t, firstClient, "GET", first+route+"missing.jar", nil), 404)
	p.awaitWorkers(context.Background())

	b := a
	b.CacheDir = t.TempDir()
	secondProxy, second, secondClient := launch(t, b)
	s3.mu.Lock()
	s3.dropBody = true
	s3.mu.Unlock()
	response := request(t, secondClient, "GET", second+route+object, nil)
	if got := body(t, response, 200); got != string(payload) || response.Header.Get("X-Cache") != "HIT" ||
		response.Header.Get("ETag") != `"upstream-tag"` {
		t.Fatalf("shared hit: len=%d headers=%v", len(got), response.Header)
	}
	body(t, request(t, secondClient, "GET", second+route+"missing.jar", nil), 404)
	res := request(t, secondClient, "GET", second+route+object, map[string]string{"Range": "bytes=1-37"})
	if got := body(t, res, 206); got != string(payload[1:38]) {
		t.Fatalf("client Range returned %q", got)
	}
	s3.mu.Lock()
	resumeFrom, droppedAt := s3.resumeFrom, s3.bodyDroppedAt
	s3.mu.Unlock()
	if droppedAt == 0 || resumeFrom != droppedAt || secondProxy.metrics.s3Retries.Load() != 1 || requests.Load() != 2 {
		t.Fatalf("dropped at=%d resumed at=%d retries=%d upstream=%d",
			droppedAt, resumeFrom, secondProxy.metrics.s3Retries.Load(), requests.Load())
	}
}

func TestS3CacheRetryPutAndDoNotOverwriteWinner(t *testing.T) {
	state, opts := testS3(t)
	conf := defaultServerConfig()
	conf.S3Cache = opts
	m := &metrics{}
	cache, err := newS3Cache(context.Background(), conf, m, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cache.transport.CloseIdleConnections)
	state.mu.Lock()
	state.failPut = true
	state.dropPutReply = true
	state.mu.Unlock()
	ctx := context.Background()
	first := &absence{Endpoint: "synthetic", CheckedAt: time.Now(), Until: time.Now().Add(time.Hour)}
	if ok, err := cache.put(ctx, "test-key", "", s3Record{Negative: first}, nil); err != nil || !ok {
		t.Fatalf("retry or ambiguous success: %v %v", ok, err)
	}
	got, err := cache.open(ctx, "test-key")
	if err != nil || got.etag == "" || got.miss.Endpoint != first.Endpoint {
		t.Fatalf("record after PUT: %+v %v", got, err)
	}
	if ok, err := cache.put(ctx, "test-key", "", s3Record{}, nil); err != nil || ok {
		t.Fatalf("create clobbered existing record: %v %v", ok, err)
	}
	if ok, err := cache.put(ctx, "test-key", got.etag, s3Record{}, nil); err != nil || !ok {
		t.Fatalf("conditional update: %v %v", ok, err)
	}
	if ok, err := cache.put(ctx, "test-key", got.etag, s3Record{Negative: first}, nil); err != nil || ok {
		t.Fatalf("stale update clobbered newer record: %v %v", ok, err)
	}
	state.mu.Lock()
	writes := state.sequence
	state.mu.Unlock()
	if writes != 2 || m.s3Retries.Load() != 1 {
		t.Fatalf("writes=%d retries=%d", writes, m.s3Retries.Load())
	}
}

func TestS3OutageIsNotAnUpstreamMiss(t *testing.T) {
	state, opts := testS3(t)
	var calls atomic.Int64
	upstream := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, "local fallback")
	})
	conf := testConfig(t, upstream)
	conf.S3Cache = opts
	p, base, client := launch(t, conf)
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	p.awaitWorkers(context.Background())
	state.mu.Lock()
	state.outageBody = true
	state.mu.Unlock()
	res := request(t, client, "GET", base+route+object, nil)
	if got := body(t, res, 200); got != "local fallback" || res.Header.Get("X-Cache") != "STALE" {
		t.Fatalf("local fallback after a body read error: %q %v", got, res.Header)
	}
	state.mu.Lock()
	state.outage = true
	state.mu.Unlock()
	res = request(t, client, "GET", base+route+object, nil)
	if got := body(t, res, 200); got != "local fallback" || res.Header.Get("X-Cache") != "STALE" {
		t.Fatalf("local fallback: %q %v", got, res.Header)
	}
	body(t, request(t, client, "GET", base+route+"not-locally-cached.jar", nil), 503)
	if calls.Load() != 1 {
		t.Fatalf("S3 outage caused %d upstream requests", calls.Load())
	}
}

func TestS3CacheSharesUpstreamCooldown(t *testing.T) {
	_, opts := testS3(t)
	var calls atomic.Int64
	upstream := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	a := testConfig(t, upstream)
	a.S3Cache = opts
	_, first, aClient := launch(t, a)
	res := request(t, aClient, "GET", first+route+"first.jar", nil)
	body(t, res, 429)
	b := a
	b.CacheDir = t.TempDir()
	_, second, bClient := launch(t, b)
	res = request(t, bClient, "GET", second+route+"second.jar", nil)
	body(t, res, 429)
	if calls.Load() != 1 || res.Header.Get("Retry-After") == "" {
		t.Fatalf("shared cooldown: upstream called %d times, headers %v", calls.Load(), res.Header)
	}
}

func TestS3CacheSharesCooldownBackoffDeadline(t *testing.T) {
	_, opts := testS3(t)
	var calls atomic.Int64
	upstream := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	})
	c := testConfig(t, upstream)
	c.S3Cache = opts
	a, initial, aClient := launch(t, c)
	body(t, request(t, aClient, "HEAD", initial+route+object, nil), 429)
	ctx := context.Background()
	dest := origin(httpsHost(hostOf(upstream)))
	scope := a.cooldownScope(dest)
	first, err := a.shared.loadCooldown(ctx, scope)
	if err != nil || first.OpenedAt.IsZero() || !first.deadline().Equal(first.OpenedAt.Add(30*time.Second)) {
		t.Fatalf("initial shared cooldown = %+v, error %v", first, err)
	}

	c.CacheDir = t.TempDir()
	_, second, bClient := launch(t, c)
	for range 99 {
		body(t, request(t, bClient, "HEAD", second+route+object, nil), 429)
	}
	unchanged, err := a.shared.loadCooldown(ctx, scope)
	if err != nil || unchanged != first {
		t.Fatalf("shared cooldown changed before reaching threshold: %+v, error %v", unchanged, err)
	}
	body(t, request(t, bClient, "HEAD", second+route+object, nil), 429)
	extended, err := a.shared.loadCooldown(ctx, scope)
	if err != nil || !extended.OpenedAt.Equal(first.OpenedAt) || !extended.deadline().Equal(first.OpenedAt.Add(time.Minute)) {
		t.Fatalf("extended shared cooldown = %+v, error %v", extended, err)
	}

	c.CacheDir = t.TempDir()
	d, third, dClient := launch(t, c)
	res := request(t, dClient, "HEAD", third+route+object, nil)
	body(t, res, 429)
	if count := res.Header.Get("X-Mvnproxy-Cooldown-Rejections"); count != "1" {
		t.Fatalf("expected a local rejection count of 1 on a new replica, got %q", count)
	}
	if until := d.destinations[dest].deadline(); calls.Load() != 1 || !until.Equal(extended.deadline()) {
		t.Fatalf("replica deadline = %v, upstream contacted %d times", until, calls.Load())
	}
}

func TestS3CacheDoesNotResumeFromChangedObject(t *testing.T) {
	state, opts := testS3(t)
	var calls atomic.Int64
	payload := strings.Repeat("synthetic content ", 1024)
	upstream := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		fmt.Fprint(w, payload)
	})
	conf := testConfig(t, upstream)
	conf.S3Cache = opts
	p, base, client := launch(t, conf)
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	p.awaitWorkers(context.Background())
	state.mu.Lock()
	state.dropBody = true
	state.changeAfterDrop = true
	state.mu.Unlock()
	body(t, request(t, client, "GET", base+route+object, nil), 503)
	if calls.Load() != 1 {
		t.Fatalf("failed conditional resume went upstream: %d requests", calls.Load())
	}
}
