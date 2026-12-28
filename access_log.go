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
	rateLimit   failure
	resolutions []*resolutionLog
	coalesced   bool
}

func recordResolution(w http.ResponseWriter, log *resolutionLog, coalesced bool) {
	if out, ok := w.(*accessResponse); ok {
		out.resolutions = append(out.resolutions, log)
		out.coalesced = out.coalesced || coalesced
	}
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
			attrs := []slog.Attr{
				slog.String("method", r.Method), slog.String("path", path), slog.Int("status", status),
				slog.Int64("bytes", bodyBytes), slog.Float64("duration_ms", float64(time.Since(start))/float64(time.Millisecond)),
				slog.String("cache", out.Header().Get("X-Cache")), slog.Bool("aborted", aborted),
			}
			if status == http.StatusTooManyRequests && out.rateLimit.status == status {
				source := "upstream"
				if count := out.rateLimit.cooldownRejections; count != 0 {
					source = "circuit_breaker"
					attrs = append(attrs, slog.Uint64("cooldown_rejections", count))
				}
				attrs = append(attrs, slog.String("rate_limit_source", source))
			}
			var steps []resolutionStep
			var omitted int
			for _, resolution := range out.resolutions {
				steps, omitted = resolution.appendTo(steps, omitted)
			}
			if len(steps) > 0 {
				attrs = append(attrs, slog.Any("resolution", steps))
			}
			if omitted > 0 {
				attrs = append(attrs, slog.Int("resolution_steps_omitted", omitted))
			}
			if out.coalesced {
				attrs = append(attrs, slog.Bool("coalesced", true))
			}
			log.LogAttrs(r.Context(), slog.LevelInfo, "http access", attrs...)
		}()
		next.ServeHTTP(out, r)
		completed = true
	})
}
