package main

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	headerSize        = 4096
	noCachedComponent = "-"
)

type record struct {
	StoredAt             time.Time
	Source               string
	Target               string
	Endpoint             string `json:",omitempty"`
	ComponentID          string `json:",omitempty"`
	Length               int64
	ContentType          string
	ETag                 string
	LastModified         string
	CacheControl         string
	RedirectURL          string        `json:",omitempty"`
	RedirectCode         int           `json:",omitempty"`
	RedirectTTL          time.Duration `json:",omitempty"`
	RedirectStaleAllowed bool          `json:",omitempty"`
}

type diskEntry struct {
	file cacheReader
	meta record
}

type cacheReader interface {
	io.ReaderAt
	io.Closer
}

type localCacheFile struct {
	*os.File
	cache *diskCache
	entry *list.Element
}

func (f *localCacheFile) markUsed() {
	d := f.cache
	d.mu.Lock()
	defer d.mu.Unlock()
	item := f.entry.Value.(*cacheItem)
	if d.items[item.key] == f.entry {
		item.lastUsedAt = time.Now()
		d.order.MoveToBack(f.entry)
	}
}

type cacheItem struct {
	key         string
	storedAt    time.Time
	admittedAt  time.Time
	lastUsedAt  time.Time
	size        int64
	componentID string
}

type diskCache struct {
	dir, stage   string
	maxBytes     int64
	maxItems     int
	mu           sync.Mutex
	items        map[string]*list.Element
	order        list.List
	bytes        int64
	components   map[string]int
	unclassified int
	evictions    cacheEvictions
	diskFull     atomic.Uint64
}

func digest(s string) string {
	d := sha256.Sum256([]byte(s))
	return hex.EncodeToString(d[:])
}

func openCache(c serverConfig) (*diskCache, error) {
	d := &diskCache{
		dir: filepath.Join(c.CacheDir, "objects"), stage: filepath.Join(c.CacheDir, "staging"),
		maxBytes: c.MaxCacheBytes, maxItems: c.MaxEntries, items: make(map[string]*list.Element),
		components: make(map[string]int),
	}
	for _, path := range []string{d.dir, d.stage} {
		if err := os.MkdirAll(path, 0700); err != nil {
			return nil, err
		}
	}
	staged, err := os.ReadDir(d.stage)
	if err != nil {
		return nil, err
	}
	for _, e := range staged {
		if strings.HasPrefix(e.Name(), "fill-") && e.Type().IsRegular() {
			if err := os.Remove(filepath.Join(d.stage, e.Name())); err != nil {
				return nil, err
			}
		}
	}
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return nil, err
	}
	var items []cacheItem
	for _, entry := range entries {
		key := entry.Name()
		if !entry.Type().IsRegular() || len(key) != 64 {
			continue
		}
		if _, err := hex.DecodeString(key); err != nil {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		written := info.ModTime()
		items = append(items, cacheItem{key: key, size: info.Size(), admittedAt: written, lastUsedAt: written})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].lastUsedAt.Before(items[j].lastUsedAt) })
	for _, item := range items {
		d.add(item)
	}
	if err := d.prune(); err != nil {
		return nil, err
	}
	for e := d.order.Front(); e != nil; e = e.Next() {
		item := e.Value.(*cacheItem)
		f, err := os.Open(filepath.Join(d.dir, item.key))
		if err != nil {
			continue
		}
		r, err := readRecord(f, item.size)
		f.Close()
		if err != nil {
			continue
		}
		item.storedAt = r.StoredAt
		if r.ComponentID != "" {
			item.componentID = r.ComponentID
			d.unclassified--
			d.countComponent(item.componentID, 1)
		}
	}
	return d, nil
}

func (d *diskCache) componentCounts() (components, unclassified int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.components), d.unclassified
}

func (d *diskCache) countComponent(id string, delta int) {
	switch id {
	case "":
		d.unclassified += delta
	case noCachedComponent:
	default:
		d.components[id] += delta
		if d.components[id] == 0 {
			delete(d.components, id)
		}
	}
}

func (d *diskCache) add(item cacheItem) {
	d.forget(item.key)
	d.items[item.key] = d.order.PushBack(&item)
	d.bytes += item.size
	d.countComponent(item.componentID, 1)
}

func (d *diskCache) forget(key string) {
	if e := d.items[key]; e != nil {
		item := e.Value.(*cacheItem)
		d.bytes -= item.size
		d.countComponent(item.componentID, -1)
		delete(d.items, key)
		d.order.Remove(e)
	}
}

func (d *diskCache) prune() error {
	for d.bytes > d.maxBytes || d.order.Len() > d.maxItems {
		reason := evictionEntries
		if d.bytes > d.maxBytes {
			reason = evictionBytes
		}
		item := d.order.Front().Value.(*cacheItem)
		if err := os.Remove(filepath.Join(d.dir, item.key)); err == nil {
			d.evictions[reason].observe(time.Since(item.admittedAt))
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		d.forget(item.key)
	}
	return nil
}

func (d *diskCache) invalidate(key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.Remove(filepath.Join(d.dir, key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	d.forget(key)
	return nil
}

func (d *diskCache) open(key string) (diskEntry, error) {
	d.mu.Lock()
	entry := d.items[key]
	d.mu.Unlock()
	f, err := os.Open(filepath.Join(d.dir, key))
	if err != nil {
		return diskEntry{}, err
	}
	info, err := f.Stat()
	if err == nil {
		if r, err := readRecord(f, info.Size()); err == nil {
			if entry != nil {
				return diskEntry{&localCacheFile{File: f, cache: d, entry: entry}, r}, nil
			}
			return diskEntry{f, r}, nil
		}
	}
	f.Close()
	return diskEntry{}, errors.New("invalid cache record")
}

func readRecord(f *os.File, size int64) (record, error) {
	var head [headerSize]byte
	var r record
	if _, err := io.ReadFull(f, head[:]); err == nil {
		if err := json.Unmarshal(bytes.TrimRight(head[:], "\x00"), &r); err == nil &&
			size >= headerSize && r.Length == size-headerSize && !r.StoredAt.IsZero() {
			return r, nil
		}
	}
	return record{}, errors.New("invalid cache record")
}

func (d *diskCache) staging() (*os.File, error) {
	f, err := os.CreateTemp(d.stage, "fill-")
	d.observeWriteError(err)
	return f, err
}

func writeRecord(f *os.File, r record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if len(b) > headerSize {
		return errors.New("cached response metadata exceeds limit")
	}
	var h [headerSize]byte
	copy(h[:], b)
	_, err = f.WriteAt(h[:], 0)
	return err
}

func (d *diskCache) commit(f *os.File, key string, r record) (err error) {
	defer func() { d.observeWriteError(err) }()
	if err := writeRecord(f, r); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.Rename(f.Name(), filepath.Join(d.dir, key)); err != nil {
		return err
	}
	now := time.Now()
	d.add(cacheItem{key: key, storedAt: r.StoredAt, admittedAt: now, lastUsedAt: now, size: r.Length + headerSize, componentID: r.ComponentID})
	return d.prune()
}
