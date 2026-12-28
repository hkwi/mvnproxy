package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	randv2 "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type s3CacheConfig struct {
	Endpoint     string   `json:"endpoint"`
	Bucket       string   `json:"bucket"`
	Region       string   `json:"region,omitempty"`
	Prefix       string   `json:"prefix,omitempty"`
	ReadTimeout  duration `json:"read_timeout,omitempty"`
	WriteTimeout duration `json:"write_timeout,omitempty"`
}

var s3BucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func (c s3CacheConfig) validate(maxObjectBytes int64) error {
	u, err := url.Parse(c.Endpoint)
	if err != nil || !httpURL(u) || u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("s3_cache.endpoint must be an HTTP(S) endpoint without credentials, path or query")
	}
	if !s3BucketName.MatchString(c.Bucket) {
		return errors.New("invalid s3_cache.bucket")
	}
	if prefix := strings.TrimSuffix(c.Prefix, "/"); c.Prefix != "" && !validPath(prefix) {
		return errors.New("invalid s3_cache.prefix")
	}
	if maxObjectBytes > 5_000_000_000-headerSize {
		return errors.New("s3_cache requires max_object_bytes within the single PUT limit")
	}
	if c.ReadTimeout > duration(time.Minute) || c.WriteTimeout > duration(30*time.Minute) {
		return errors.New("s3_cache timeout exceeds the allowed limit")
	}
	return nil
}

type s3API interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
}

type s3Cache struct {
	client                    s3API
	transport                 *http.Transport
	bucket, prefix            string
	readTimeout, writeTimeout time.Duration
	maxObjectBytes            int64
	metrics                   *metrics
	log                       *slog.Logger
}

func newS3Cache(ctx context.Context, c serverConfig, m *metrics, log *slog.Logger) (*s3Cache, error) {
	o := c.S3Cache
	region := o.Region
	if region == "" {
		region = "us-east-1"
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableCompression = true
	transport.DialContext = (&net.Dialer{Timeout: time.Duration(c.ConnectTimeout), KeepAlive: 30 * time.Second}).DialContext
	transport.ResponseHeaderTimeout = time.Duration(c.HeaderTimeout)
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region), awsconfig.WithHTTPClient(client))
	if err != nil {
		return nil, err
	}
	prefix := strings.TrimSuffix(o.Prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	r, w := time.Duration(o.ReadTimeout), time.Duration(o.WriteTimeout)
	if r == 0 {
		r = 10 * time.Second
	}
	if w == 0 {
		w = 25 * time.Second
	}
	return &s3Cache{
		client: s3.NewFromConfig(cfg, func(s *s3.Options) {
			s.BaseEndpoint = aws.String(o.Endpoint)
			s.UsePathStyle = true
			s.Retryer = aws.NopRetryer{}
			s.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			s.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		}),
		transport: transport, bucket: o.Bucket, prefix: prefix + "mvnproxy-cache-v1/",
		readTimeout: r, writeTimeout: w, maxObjectBytes: c.MaxObjectBytes, metrics: m, log: log,
	}, nil
}

type s3Record struct {
	Generation     string          `json:"generation"`
	Positive       *record         `json:"positive,omitempty"`
	Negative       *absence        `json:"negative,omitempty"`
	Cooldown       *time.Time      `json:"cooldown,omitempty"`
	CooldownWindow *cooldownWindow `json:"cooldown_window,omitempty"`
}

type cacheSnapshot struct {
	entry diskEntry
	miss  absence
	etag  string
}

func s3Status(err error) int {
	var resp *smithyhttp.ResponseError
	if errors.As(err, &resp) {
		return resp.HTTPStatusCode()
	}
	return 0
}

func missingS3Key(err error) bool {
	var api smithy.APIError
	return errors.As(err, &api) && api.ErrorCode() == "NoSuchKey"
}

func retryS3(err error) bool {
	status := s3Status(err)
	if status != 0 {
		return status == 408 || status == 429 || status == 500 || status == 502 ||
			status == 503 || status == 504
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrClosedPipe)
}

const s3Attempts = 4

func (s *s3Cache) retryWait(ctx context.Context, attempt int) bool {
	if attempt+1 >= s3Attempts || ctx.Err() != nil {
		return false
	}
	delay := time.Duration(1<<attempt) * 100 * time.Millisecond
	t := time.NewTimer(delay/2 + randv2.N(delay))
	defer t.Stop()
	select {
	case <-t.C:
		s.metrics.s3Retries.Add(1)
		return true
	case <-ctx.Done():
		return false
	}
}

type s3Range struct {
	etag  string
	total int64
}

func (s *s3Cache) readRange(ctx context.Context, key string, offset int64, dst []byte, expected s3Range) (s3Range, error) {
	ctx, cancel := context.WithTimeout(ctx, s.readTimeout)
	defer cancel()
	var err error
	for attempt := 0; ; attempt++ {
		start, end := offset, offset+int64(len(dst))-1
		got, n, readErr := s.rangeAttempt(ctx, key, start, end, dst, expected)
		if readErr == nil {
			return got, nil
		}
		if expected.etag != "" && missingS3Key(readErr) {
			return s3Range{}, errors.New("shared cache object disappeared while reading")
		}
		err = readErr
		if got.etag != "" {
			expected = got
		}
		if !retryS3(err) || !s.retryWait(ctx, attempt) {
			return s3Range{}, err
		}
		offset += int64(n)
		dst = dst[n:]
	}
}

func (s *s3Cache) rangeAttempt(ctx context.Context, key string, start, end int64, dst []byte, expected s3Range) (s3Range, int, error) {
	attempt, cancel := context.WithTimeout(ctx, max(s.readTimeout/2, time.Millisecond))
	defer cancel()
	in := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key),
		Range: aws.String(fmt.Sprintf("bytes=%d-%d", start, end))}
	if expected.etag != "" {
		in.IfMatch = aws.String(expected.etag)
	}
	out, err := s.client.GetObject(attempt, in)
	if err != nil {
		return s3Range{}, 0, err
	}
	defer out.Body.Close()
	cr := aws.ToString(out.ContentRange)
	got := s3Range{etag: aws.ToString(out.ETag)}
	head, size, found := strings.Cut(cr, "/")
	got.total, err = strconv.ParseInt(size, 10, 64)
	if !found || err != nil || head != fmt.Sprintf("bytes %d-%d", start, end) ||
		got.total <= end || got.total > s.maxObjectBytes+headerSize || got.etag == "" ||
		(expected.etag != "" && got != expected) || aws.ToInt64(out.ContentLength) != int64(len(dst)) {
		return s3Range{}, 0, errors.New("unexpected shared cache range or object version")
	}
	n, err := io.ReadFull(out.Body, dst)
	return got, n, err
}

func (s *s3Cache) load(ctx context.Context, key string) (s3Record, s3Range, error) {
	var b [headerSize]byte
	got, err := s.readRange(ctx, key, 0, b[:], s3Range{})
	if err != nil {
		if missingS3Key(err) {
			return s3Record{}, s3Range{}, nil
		}
		return s3Record{}, s3Range{}, err
	}
	var rec s3Record
	if err := json.Unmarshal(bytes.TrimRight(b[:], "\x00"), &rec); err != nil || rec.Generation == "" ||
		(rec.Positive != nil && rec.Negative != nil) ||
		(rec.Cooldown != nil && (rec.Positive != nil || rec.Negative != nil)) ||
		(rec.CooldownWindow != nil && (rec.Cooldown == nil || !rec.Cooldown.Equal(rec.CooldownWindow.deadline()) ||
			rec.CooldownWindow.Backoff < 0 || rec.CooldownWindow.Backoff > maxCooldownBackoff)) ||
		(rec.Positive == nil && got.total != headerSize) ||
		(rec.Positive != nil && (rec.Positive.Length != got.total-headerSize || rec.Positive.StoredAt.IsZero())) {
		return s3Record{}, s3Range{}, errors.New("invalid shared cache record")
	}
	return rec, got, nil
}

func (s *s3Cache) open(ctx context.Context, key string) (cacheSnapshot, error) {
	key = s.prefix + "objects/" + key
	rec, got, err := s.load(ctx, key)
	snap := cacheSnapshot{etag: got.etag}
	if err != nil {
		return snap, err
	}
	if rec.Positive != nil {
		snap.entry = diskEntry{&s3Reader{ctx: ctx, store: s, key: key, object: got}, *rec.Positive}
	}
	if rec.Negative != nil {
		snap.miss = *rec.Negative
	}
	return snap, nil
}

type s3Reader struct {
	ctx       context.Context
	store     *s3Cache
	key       string
	object    s3Range
	mu        sync.Mutex
	start     int64
	data      []byte
	localCopy func() diskEntry
}

func (f *s3Reader) Close() error { return nil }

func (f *s3Reader) ReadAt(p []byte, offset int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if offset < 0 {
		return 0, errors.New("negative S3 read offset")
	}
	const chunkSize = 1 << 20
	var n int
	for len(p) != 0 {
		if offset >= f.object.total {
			return n, io.EOF
		}
		if offset < f.start || offset >= f.start+int64(len(f.data)) {
			size := int(min(chunkSize, f.object.total-offset))
			if cap(f.data) < size {
				f.data = make([]byte, size)
			} else {
				f.data = f.data[:size]
			}
			if _, err := f.store.readRange(f.ctx, f.key, offset, f.data, f.object); err != nil {
				f.data = nil
				return n, err
			}
			f.start = offset
		}
		copied := copy(p, f.data[offset-f.start:])
		n += copied
		offset += int64(copied)
		p = p[copied:]
	}
	return n, nil
}

func (s *s3Cache) put(ctx context.Context, key, expected string, rec s3Record, file *os.File) (bool, error) {
	return s.putKey(ctx, s.prefix+"objects/"+key, expected, rec, file)
}

func (s *s3Cache) putKey(ctx context.Context, key, expected string, rec s3Record, file *os.File) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return false, err
	}
	rec.Generation = hex.EncodeToString(id[:])
	header, err := json.Marshal(rec)
	if err != nil || len(header) > headerSize {
		return false, errors.New("shared cache metadata exceeds header limit")
	}
	header = append(header, make([]byte, headerSize-len(header))...)
	var body io.ReadSeeker = bytes.NewReader(header)
	size := int64(headerSize)
	if file != nil && rec.Positive != nil {
		size += rec.Positive.Length
		if _, err := file.WriteAt(header, 0); err != nil {
			return false, err
		}
		body = io.NewSectionReader(file, 0, size)
	}
	in := &s3.PutObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key), Body: body,
		ContentLength: aws.Int64(size), ContentType: aws.String("application/octet-stream")}
	if expected == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(expected)
	}
	for attempt := 0; ; attempt++ {
		if _, err := body.Seek(0, io.SeekStart); err != nil {
			return false, err
		}
		request, done := context.WithTimeout(ctx, max(s.writeTimeout/2, time.Millisecond))
		_, err := s.client.PutObject(request, in)
		done()
		if err == nil {
			return true, nil
		}
		if !retryS3(err) && s3Status(err) != 412 && s3Status(err) != 409 {
			return false, err
		}
		current, version, checkErr := s.load(ctx, key)
		if checkErr != nil {
			return false, checkErr
		}
		if current.Generation == rec.Generation {
			return true, nil
		}
		if version.etag != expected {
			return false, nil
		}
		if !s.retryWait(ctx, attempt) {
			return false, err
		}
	}
}

func (r s3Record) cooldownState() cooldownWindow {
	if r.CooldownWindow != nil {
		return *r.CooldownWindow
	}
	if r.Cooldown != nil {
		return cooldownWindow{MinUntil: *r.Cooldown}
	}
	return cooldownWindow{}
}

func (s *s3Cache) loadCooldown(ctx context.Context, scope string) (cooldownWindow, error) {
	rec, _, err := s.load(ctx, s.prefix+"cooldowns/"+scope)
	return rec.cooldownState(), err
}

func (s *s3Cache) extendCooldown(ctx context.Context, scope string, window cooldownWindow) error {
	ctx, cancel := context.WithTimeout(ctx, s.writeTimeout)
	defer cancel()
	key := s.prefix + "cooldowns/" + scope
	for attempt := 0; attempt < s3Attempts; attempt++ {
		rec, version, err := s.load(ctx, key)
		if err != nil {
			return err
		}
		now := time.Now()
		existing := rec.cooldownState()
		merged := existing.merge(now, window)
		if !merged.deadline().After(now) || merged == existing {
			return nil
		}
		until := merged.deadline()
		ok, err := s.putKey(ctx, key, version.etag, s3Record{Cooldown: &until, CooldownWindow: &merged}, nil)
		if err != nil || ok {
			return err
		}
	}
	return errors.New("shared upstream cooldown changed concurrently")
}

type deferredResponse struct {
	http.ResponseWriter
	code int
	sent bool
}

func (w *deferredResponse) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
}

func (w *deferredResponse) Write(p []byte) (int, error) {
	if !w.sent {
		w.sent = true
		if w.code == 0 {
			w.code = http.StatusOK
		}
		w.ResponseWriter.WriteHeader(w.code)
	}
	return w.ResponseWriter.Write(p)
}

type checkedContent struct {
	*io.SectionReader
	failure error
}

func (c *checkedContent) Read(p []byte) (int, error) {
	if c.failure != nil {
		return 0, c.failure
	}
	n, err := c.SectionReader.Read(p)
	if err != nil && err != io.EOF {
		c.failure = err
	}
	return n, err
}

func (f *s3Reader) serve(w http.ResponseWriter, req *http.Request, name string, mod time.Time, length int64) {
	file := &s3Reader{ctx: req.Context(), store: f.store, key: f.key, object: f.object}
	content := &checkedContent{SectionReader: io.NewSectionReader(file, headerSize, length)}
	response := &deferredResponse{ResponseWriter: w}
	http.ServeContent(response, req, path.Base(name), mod, content)
	if content.failure != nil {
		f.store.metrics.s3Failures.Add(1)
		f.store.log.Warn("shared cache stream failed", "key", f.key, "error", content.failure, "response_started", response.sent)
		if response.sent {
			panic(http.ErrAbortHandler)
		}
		for _, h := range []string{"Content-Length", "Content-Range", "Content-Type", "ETag", "Last-Modified", "X-Cache"} {
			w.Header().Del(h)
		}
		if retryS3(content.failure) && f.localCopy != nil {
			if local := f.localCopy(); local.file != nil {
				defer local.file.Close()
				serveEntry(w, req, name, local, "STALE")
				return
			}
		}
		writeFailure(w, storageUnavailable)
		return
	}
	if !response.sent {
		w.WriteHeader(response.code)
	}
}
