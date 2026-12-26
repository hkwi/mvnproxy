package main

import (
	"errors"
	"log/slog"
	"net/http"
	"time"
)

type accessResponse struct {
	http.ResponseWriter
	status      int
	bytes       int64
	writeFailed bool
}

func (w *accessResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *accessResponse) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
}

func (w *accessResponse) Write(body []byte) (int, error) {
	n, err := w.ResponseWriter.Write(body)
	if w.status == 0 && (err == nil || n > 0) {
		w.status = http.StatusOK
	}
	w.bytes += int64(n)
	w.writeFailed = w.writeFailed || err != nil
	return n, err
}

func (w *accessResponse) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err == nil && w.status == 0 {
		w.status = http.StatusOK
	}
	w.writeFailed = w.writeFailed || (err != nil && !errors.Is(err, http.ErrNotSupported))
	return err
}

func withAccessLog(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := &accessResponse{ResponseWriter: w}
		completed := false
		defer func() {
			status := out.status
			aborted := !completed || out.writeFailed || r.Context().Err() != nil
			if status == 0 && !aborted {
				status = http.StatusOK
			}
			path := r.URL.EscapedPath()
			if !aborted && status >= 200 && status < 300 && (path == "/healthz" || path == "/metrics") {
				return
			}
			bodyBytes := out.bytes
			if r.Method == http.MethodHead {
				bodyBytes = 0
			}
			log.Info("http access", "method", r.Method, "path", path, "status", status, "bytes", bodyBytes,
				"duration_ms", float64(time.Since(start))/float64(time.Millisecond),
				"cache", out.Header().Get("X-Cache"), "aborted", aborted)
		}()
		next.ServeHTTP(out, r)
		completed = true
	})
}
