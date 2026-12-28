package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type fillState struct {
	forward       *fill
	forwardBefore time.Time
	file          cacheReader
	meta          record
	available     int64
	done          bool
	failure       failure
	label         string
	changed       chan struct{}
}

type fill struct {
	mu   sync.Mutex
	refs int
	keys []string // protected by proxy.fillsMu
	fillState
	resolution resolutionLog
}

func (f *fill) retain() {
	f.mu.Lock()
	f.refs++
	f.mu.Unlock()
}

func (f *fill) release() {
	f.mu.Lock()
	f.refs--
	if f.refs != 0 {
		f.mu.Unlock()
		return
	}
	forward, file := f.forward, f.file
	f.mu.Unlock()
	if file != nil {
		file.Close()
	}
	if forward != nil {
		forward.release()
	}
}

func (f *fill) link(target *fill, deadline time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forward, f.forwardBefore = target, deadline
	f.wake()
}

func (f *fill) state() fillState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fillState
}

func (f *fill) wake() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fill) publish(file *os.File, r record, label string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.file, f.meta, f.label = file, r, label
	f.wake()
}

func (f *fill) progress(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.available = n
	f.wake()
}

func (f *fill) cached(entry diskEntry, label string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.file, f.meta, f.available = entry.file, entry.meta, entry.meta.Length
	f.label = label
}

func (f *fill) complete(fail failure) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.file != nil && fail.status == 0 {
		f.meta.Length = f.available
	}
	f.done, f.failure = true, fail
	f.wake()
}

func (p *proxy) fillCount() int {
	p.fillsMu.Lock()
	defer p.fillsMu.Unlock()
	return p.activeFills
}

func (p *proxy) join(target originObject) (*fill, bool) {
	key := target.fillKey()
	p.fillsMu.Lock()
	defer p.fillsMu.Unlock()
	if f := p.fills[key]; f != nil {
		f.retain()
		p.metrics.joined.Add(1)
		return f, true
	}
	if p.ctx.Err() != nil {
		return nil, false
	}
	f := &fill{refs: 2, keys: []string{key}, fillState: fillState{changed: make(chan struct{})}}
	p.fills[key] = f
	p.activeFills++
	p.metrics.fills.Add(1)
	p.workers.Add(1)
	go func() {
		defer p.workers.Done()
		fail := p.runFill(f, target)
		p.fillsMu.Lock()
		f.complete(fail)
		for _, k := range f.keys {
			delete(p.fills, k)
		}
		p.activeFills--
		p.fillsMu.Unlock()
		f.release()
	}()
	return f, false
}

func (p *proxy) runFill(f *fill, target originObject) failure {
	ctx, cancel := context.WithTimeout(p.ctx, time.Duration(p.FetchTimeout))
	defer cancel()
	return p.fillOrigin(withResolutionLog(ctx, &f.resolution), f, target, p.MaxRedirects)
}

func (p *proxy) fillOrigin(ctx context.Context, f *fill, target originObject, budget int) failure {
	r, key := target.host.resolver, target.cacheKey()
	snap, lookupErr := p.readCache(ctx, r, key)
	if lookupErr != nil {
		logResolution(ctx, resolutionStep{Event: "cache_lookup_failed", Host: target.host.name})
		if local := p.openFor(r, key); local.file != nil {
			if checkPositiveStale(ctx, local, target, storageUnavailable).reason == "" {
				f.cached(local, "STALE")
				return failure{}
			}
			local.file.Close()
		}
		return storageUnavailable
	}
	old := snap.entry
	if old.file != nil {
		if p.usePositive(target, old.meta) {
			logResolution(ctx, resolutionStep{Event: "cache_hit", Host: target.host.name, Positive: "usable"})
			f.cached(old, "HIT")
			return failure{}
		}
		defer func() {
			if old.file != nil {
				old.file.Close()
			}
		}()
	}
	var oldMeta *record
	if old.file != nil {
		oldMeta = &old.meta
	}
	result := p.resolve(ctx, target, http.MethodGet, oldMeta, snap.miss, budget)
	if next := result.redirect; next != nil {
		return p.fillRedirect(ctx, f, next, budget-next.hops)
	}
	if result.response == nil && result.cached.file == nil {
		refusal := checkPositiveStale(ctx, old, target, result.failure)
		if refusal.reason == "" {
			f.cached(old, "STALE")
			old.file = nil
			return failure{}
		}
		if result.failure.status == http.StatusNotFound {
			if p.shared != nil {
				miss, _ := p.cacheableMiss(ctx, target, result.upstreamResult)
				if miss != nil || (old.file != nil && result.endpoint != "") {
					p.commitShared(key, snap.etag, s3Record{Negative: miss}, nil)
					p.invalidateLocal(key)
				}
			} else if old.file != nil {
				p.invalidateLocal(key)
			}
		}
		return p.withStaleMiss(ctx, target.host, snap.miss, result.failure)
	}
	var meta record
	var reader io.Reader
	var cacheable bool
	var label string
	if shared := result.cached; shared.file != nil {
		defer shared.file.Close()
		meta = shared.meta
		reader = io.NewSectionReader(shared.file, headerSize, meta.Length)
		cacheable, label = true, "HIT"
		p.metrics.hits.Add(1)
	} else {
		defer result.response.Body.Close()
		meta = responseRecord(result)
		cacheable = mayStore(result.response.Header)
		reader = result.response.Body
		if result.response.StatusCode == http.StatusNotModified {
			meta = old.meta
			meta.StoredAt = time.Now()
			meta.Endpoint = result.endpoint
			for _, v := range []struct {
				key string
				dst *string
			}{{"ETag", &meta.ETag}, {"Last-Modified", &meta.LastModified}, {"Cache-Control", &meta.CacheControl}} {
				if s := smallHeader(result.response.Header.Get(v.key)); s != "" {
					*v.dst = s
				}
			}
			reader = io.NewSectionReader(old.file, headerSize, old.meta.Length)
		}
	}
	if meta.Length > p.MaxObjectBytes {
		p.log.Warn("object exceeds cache proxy size limit", "upstream", result.source, "key", key, "size", meta.Length)
		return failure{status: http.StatusBadGateway}
	}
	tmp, err := p.cache.staging()
	if err != nil {
		p.log.Error("staging file creation failed", "key", key, "error", err)
		return failure{status: http.StatusServiceUnavailable}
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	f.publish(tmp, meta, label)

	n, err := p.cache.copyToFill(ctx, f, tmp, reader, meta.Length, p.MaxObjectBytes)
	if err != nil {
		p.log.Warn("cache fill incomplete", "upstream", result.source, "key", key, "bytes", n, "error", err)
		return failure{status: http.StatusBadGateway}
	}
	// The upstream limit protects the transfer, not the local cache commit.
	if result.response != nil {
		result.response.Body.Close()
	}
	meta.Length = n
	if cacheable {
		meta.ComponentID = noCachedComponent
		if target.exactURL == nil {
			meta.ComponentID = r.componentID(target.path)
		}
		if p.shared == nil || p.commitShared(key, snap.etag, s3Record{Positive: &meta}, tmp) {
			if err := p.cache.commit(tmp, key, meta); err != nil {
				p.log.Error("cache commit failed", "key", key, "error", err)
			}
		}
	} else if old.file != nil {
		if p.shared != nil {
			p.commitShared(key, snap.etag, s3Record{}, nil)
		}
		p.invalidateLocal(key)
	}
	p.negative.forget(key)
	return failure{}
}

func (p *proxy) commitShared(key, etag string, item s3Record, file *os.File) bool {
	stored, err := p.shared.put(p.ctx, key, etag, item, file)
	if err != nil {
		p.metrics.s3Failures.Add(1)
		p.log.Error("shared cache commit failed", "key", key, "error", err)
	}
	return stored
}

func (p *proxy) invalidateLocal(key string) {
	if err := p.cache.invalidate(key); err != nil {
		p.log.Error("cache invalidation failed", "key", key, "error", err)
	}
}

func (p *proxy) fillRedirect(ctx context.Context, f *fill, next *redirectedObject, budget int) failure {
	key := next.fillKey()
	p.fillsMu.Lock()
	if target := p.fills[key]; target != nil {
		// Register links under fillsMu so two fills cannot link to each other.
		for dep := target; dep != nil; dep = dep.state().forward {
			if dep == f {
				p.fillsMu.Unlock()
				return failure{status: http.StatusBadGateway}
			}
		}
		deadline, _ := ctx.Deadline()
		target.retain()
		f.link(target, deadline)
		p.fillsMu.Unlock()
		p.metrics.joined.Add(1)
		return failure{}
	}
	p.fills[key] = f
	f.keys = append(f.keys, key)
	p.fillsMu.Unlock()
	return p.fillOrigin(ctx, f, next.originObject, budget)
}

func hasDirective(value string, names ...string) bool {
	for _, d := range strings.Split(value, ",") {
		name, _, _ := strings.Cut(strings.TrimSpace(d), "=")
		for _, n := range names {
			if strings.EqualFold(strings.TrimSpace(name), n) {
				return true
			}
		}
	}
	return false
}

func mayStore(h http.Header) bool {
	for _, v := range h.Values("Cache-Control") {
		if hasDirective(v, "no-store", "private") {
			return false
		}
	}
	for _, v := range h.Values("Vary") {
		for _, d := range strings.Split(v, ",") {
			if d = strings.TrimSpace(d); d != "" && !strings.EqualFold(d, "Accept-Encoding") {
				return false
			}
		}
	}
	return true
}

func (d *diskCache) copyToFill(ctx context.Context, f *fill, out *os.File, in io.Reader, expected, limit int64) (int64, error) {
	buf := make([]byte, 64<<10)
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		n, err := in.Read(buf)
		if n > 0 {
			if int64(n) > limit-written || expected >= 0 && int64(n) > expected-written {
				return written, errors.New("upstream response exceeded its size limit")
			}
			if _, werr := out.WriteAt(buf[:n], headerSize+written); werr != nil {
				d.observeWriteError(werr)
				return written, werr
			}
			written += int64(n)
			f.progress(written)
		}
		if err == io.EOF {
			if expected >= 0 && expected != written {
				return written, io.ErrUnexpectedEOF
			}
			return written, nil
		}
		if err != nil {
			return written, err
		}
	}
}

func (p *proxy) serveFill(w http.ResponseWriter, req *http.Request, f *fill, object, label string) {
	recordResolution(w, &f.resolution, label == "COALESCED")
	buffered := needsStored(req.Header)
	var sent int64
	started := false
	ctx := req.Context()
	for {
		if ctx.Err() != nil {
			if req.Context().Err() != nil {
				return
			}
			if started {
				panic(http.ErrAbortHandler)
			}
			p.replyFailure(w, failure{status: http.StatusGatewayTimeout})
			return
		}
		state := f.state()
		if state.forward != nil {
			if deadline, ok := ctx.Deadline(); !ok || state.forwardBefore.Before(deadline) {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, state.forwardBefore)
				defer cancel()
			}
			f, label = state.forward, "COALESCED"
			recordResolution(w, &f.resolution, true)
			continue
		}
		if state.done && state.failure.status != 0 {
			if started {
				p.metrics.failures.Add(1)
				panic(http.ErrAbortHandler)
			}
			p.replyFailure(w, state.failure)
			return
		}
		currentLabel := label
		if state.label != "" {
			currentLabel = state.label
		}
		if state.done && !started {
			serveEntry(w, req, object, diskEntry{state.file, state.meta}, currentLabel)
			return
		}
		sendable := state.available
		if !state.done && state.meta.Length >= 0 && sendable == state.meta.Length {
			sendable--
		}
		if !buffered && state.file != nil && sendable > sent {
			if !started {
				setHeaders(w, state.meta, currentLabel)
				if state.meta.Length >= 0 {
					w.Header().Set("Content-Length", strconv.FormatInt(state.meta.Length, 10))
				}
				trackCacheResponse(w, state.file).WriteHeader(http.StatusOK)
				started = true
			}
			n, err := io.Copy(w, io.NewSectionReader(state.file, headerSize+sent, sendable-sent))
			if err != nil {
				return
			}
			if n != sendable-sent {
				p.log.Error("staged file ended early", "available", sendable, "sent", sent+n)
				panic(http.ErrAbortHandler)
			}
			sent += n
			if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return
			}
		}
		if state.done {
			return
		}
		select {
		case <-ctx.Done():
		case <-state.changed:
		}
	}
}

func needsStored(h http.Header) bool {
	for _, key := range []string{"Range", "If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if h.Get(key) != "" {
			return true
		}
	}
	return false
}
