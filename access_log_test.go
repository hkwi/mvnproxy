package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type accessEvent struct {
	Time     string  `json:"time"`
	Message  string  `json:"msg"`
	Method   string  `json:"method"`
	Path     string  `json:"path"`
	Status   int     `json:"status"`
	Bytes    int64   `json:"bytes"`
	Duration float64 `json:"duration_ms"`
	Cache    string  `json:"cache"`
	Aborted  bool    `json:"aborted"`
}

func TestAccessLogJSONLines(t *testing.T) {
	var logs bytes.Buffer
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			return
		case "/metrics":
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		case "/repository/public/busy.pom":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("busy"))
		default:
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write([]byte("data"))
		}
	})
	handler := withAccessLog(next, slog.New(slog.NewJSONHandler(&logs, nil)))
	for _, tc := range []struct{ method, target string }{
		{http.MethodGet, "/repository/public/busy.pom?token=synthetic-query-secret"},
		{http.MethodHead, "/repository/public/example%20file.jar"},
		{http.MethodGet, "/healthz"},
		{http.MethodGet, "/metrics"},
		{http.MethodPost, "/metrics"},
	} {
		req := httptest.NewRequest(tc.method, tc.target, nil)
		req.Header.Set("Authorization", "Bearer synthetic-header-secret")
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}
	if strings.Contains(logs.String(), "synthetic-") {
		t.Fatal("request credentials or query leaked into access logs")
	}
	lines := bytes.Split(bytes.TrimSuffix(logs.Bytes(), []byte("\n")), []byte("\n"))
	want := []accessEvent{
		{Method: "GET", Path: "/repository/public/busy.pom", Status: 503, Bytes: 4},
		{Method: "HEAD", Path: "/repository/public/example%20file.jar", Status: 200, Cache: "HIT"},
		{Method: "POST", Path: "/metrics", Status: 405},
	}
	if len(lines) != len(want) || !bytes.HasSuffix(logs.Bytes(), []byte("\n")) {
		t.Fatalf("expected three JSON lines, got %q", logs.String())
	}
	for i, line := range lines {
		var event accessEvent
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		if event.Message != "http access" || event.Time == "" || event.Duration < 0 {
			t.Errorf("line %d: invalid log metadata: %+v", i, event)
		}
		event.Message, event.Time, event.Duration = "", "", 0
		if event != want[i] {
			t.Errorf("line %d = %+v; want %+v", i, event, want[i])
		}
	}
}

func TestAccessLogPreservesFlushAndRecordsAbort(t *testing.T) {
	var logs bytes.Buffer
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("partial"))
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("flush: %v", err)
		}
		panic(http.ErrAbortHandler)
	})
	handler := withAccessLog(next, slog.New(slog.NewJSONHandler(&logs, nil)))
	w := httptest.NewRecorder()
	func() {
		defer func() {
			if got := recover(); got != http.ErrAbortHandler {
				t.Errorf("panic = %v; want ErrAbortHandler", got)
			}
		}()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/repository/public/widget.jar", nil))
	}()
	if !w.Flushed || w.Body.String() != "partial" {
		t.Fatalf("unexpected streamed response: flushed=%v, body=%q", w.Flushed, w.Body.String())
	}
	var event accessEvent
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	if event.Status != http.StatusOK || event.Bytes != int64(len("partial")) || !event.Aborted {
		t.Errorf("unexpected abort event: %+v", event)
	}
}
