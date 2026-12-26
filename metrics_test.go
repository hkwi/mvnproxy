package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestResponseMetricsAndCircuitBreakerLog(t *testing.T) {
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect.jar":
			http.Redirect(w, r, "/object.jar", http.StatusFound)
		case "/object.jar", "/other/object.jar":
			w.WriteHeader(http.StatusOK)
		case "/unavailable.jar":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	other := remote(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	const instanceID = "test-cache-instance"
	c := testConfig(t, up, hostConfig{InstanceID: instanceID, Mirrors: []string{hostOf(mirror)}})
	testOrigin(c, other, "/repository/other/", hostConfig{CAFile: c.hosts[hostOf(up)].CAFile})
	var logs bytes.Buffer
	p, err := newProxy(context.Background(), c, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.closeIdleConnections)
	if err := p.openStorage(); err != nil {
		t.Fatal(err)
	}

	do := func(method, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != want {
			t.Fatalf("%s %s: status=%d; want %d", method, path, w.Code, want)
		}
		return w
	}
	do(http.MethodHead, route+"redirect.jar", http.StatusOK)
	do(http.MethodHead, route+"absent.jar", http.StatusNotFound)
	do(http.MethodHead, route+"unavailable.jar", http.StatusTooManyRequests)
	do(http.MethodHead, "/repository/other/object.jar", http.StatusOK)
	text := do(http.MethodGet, "/metrics", http.StatusOK).Body.String()
	if strings.Contains(text, instanceID) {
		t.Fatal("the cache instance ID appeared in metrics")
	}
	for _, want := range []string{
		`maven_proxy_upstream_responses_total{code="429",upstream="host:` + hostOf(up) + `",origin="` + mirror + `"} 1`,
		`maven_proxy_upstream_responses_total{code="302",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		`maven_proxy_upstream_responses_total{code="200",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		`maven_proxy_upstream_responses_total{code="200",upstream="host:` + hostOf(other) + `",origin="` + other + `"} 1`,
		`maven_proxy_upstream_responses_total{code="404",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		`maven_proxy_upstream_responses_total{code="503",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		"maven_proxy_upstream_429_total 1",
	} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("missing %s in metrics:\n%s", want, text)
		}
	}
	opened := 0
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte{'\n'}) {
		var event struct {
			Message  string    `json:"msg"`
			Upstream string    `json:"upstream"`
			Origin   string    `json:"origin"`
			Status   int       `json:"status"`
			Opened   bool      `json:"circuit_breaker_opened"`
			ResumeAt time.Time `json:"resume_at"`
		}
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatal(err)
		}
		if event.Message != "upstream circuit breaker opened" {
			continue
		}
		opened++
		if event.Upstream != "host:"+hostOf(up) || event.Origin != mirror || event.Status != http.StatusTooManyRequests ||
			!event.Opened || !event.ResumeAt.After(time.Now()) {
			t.Errorf("unexpected log event: %+v", event)
		}
	}
	if opened != 1 {
		t.Errorf("wanted one circuit breaker opening, got %d", opened)
	}
}

func TestCooldownReportsOnlyOpeningTransition(t *testing.T) {
	var c cooldown
	now := time.Now()
	if c.pause(now) || !c.pause(now.Add(time.Minute)) || c.pause(now.Add(2*time.Minute)) {
		t.Fatal("expected only the start of a non-zero cooldown to count as opening")
	}
}

func TestPendingFillsDoNotBlockAnotherOrigin(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte("synthetic artifact"))
	})
	other := remote(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("other artifact"))
	})
	defer unblock()
	c := testConfig(t, up)
	c.OriginConcurrent = 1
	c.QueueTimeout = duration(8 * time.Second)
	c.FetchTimeout = duration(10 * time.Second)
	testOrigin(c, other, "/repository/other/", hostConfig{CAFile: c.hosts[hostOf(up)].CAFile})
	p, _, _ := launch(t, c)
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	checkActive := func(want int) {
		t.Helper()
		text := get("/metrics").Body.String()
		if !strings.Contains(text, fmt.Sprintf("maven_proxy_active_fills %d\n", want)) {
			t.Errorf("expected %d active fills, got metrics:\n%s", want, text)
		}
	}
	const pending = 32
	done := make(chan int, pending)
	for i := range pending {
		go func() { done <- get(fmt.Sprintf("%sslow-%d.jar", route, i)).Code }()
	}
	await(t, started)
	for until := time.Now().Add(2 * time.Second); p.fillCount() < pending && time.Now().Before(until); {
		time.Sleep(time.Millisecond)
	}
	checkActive(pending)
	if n := calls.Load(); n != 1 {
		t.Fatalf("busy upstream got %d requests; want 1", n)
	}
	if w := get("/repository/other/object.jar"); w.Code != http.StatusOK || w.Body.String() != "other artifact" {
		t.Fatalf("free upstream: status=%d, body=%q", w.Code, w.Body.String())
	}

	unblock()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for range pending {
		select {
		case status := <-done:
			if status != http.StatusOK {
				t.Errorf("queued GET: status=%d; want 200", status)
			}
		case <-timer.C:
			t.Fatal("queued fills did not finish")
		}
	}
	p.workers.Wait()
	checkActive(0)
}
