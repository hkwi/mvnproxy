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
	"time"
)

const headerSize = 4096

type record struct {
	StoredAt     time.Time
	Source       string
	Target       string
	Endpoint     string `json:",omitempty"`
	Length       int64
	ContentType  string
	ETag         string
	LastModified string
	CacheControl string
}

type diskEntry struct {
	file *os.File
	meta record
}

type cacheItem struct {
	key  string
	at   time.Time
	size int64
}

type diskCache struct {
	dir, stage string
	maxBytes   int64
	maxItems   int
	mu         sync.Mutex
	items      map[string]*list.Element
	order      list.List
	bytes      int64
}

func digest(s string) string {
	d := sha256.Sum256([]byte(s))
	return hex.EncodeToString(d[:])
}

func openCache(c config) (*diskCache, error) {
	d := &diskCache{
		dir: filepath.Join(c.CacheDir, "objects"), stage: filepath.Join(c.CacheDir, "staging"),
		maxBytes: c.MaxCacheBytes, maxItems: c.MaxEntries, items: make(map[string]*list.Element),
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
		items = append(items, cacheItem{key, info.ModTime(), info.Size()})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].at.Before(items[j].at) })
	for _, item := range items {
		d.add(item)
	}
	return d, d.prune()
}

func (d *diskCache) add(item cacheItem) {
	d.forget(item.key)
	d.items[item.key] = d.order.PushBack(item)
	d.bytes += item.size
}

func (d *diskCache) forget(key string) {
	if e := d.items[key]; e != nil {
		d.bytes -= e.Value.(cacheItem).size
		delete(d.items, key)
		d.order.Remove(e)
	}
}

func (d *diskCache) prune() error {
	for d.bytes > d.maxBytes || d.order.Len() > d.maxItems {
		key := d.order.Front().Value.(cacheItem).key
		if err := os.Remove(filepath.Join(d.dir, key)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		d.forget(key)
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
	f, err := os.Open(filepath.Join(d.dir, key))
	if err != nil {
		return diskEntry{}, err
	}
	var head [headerSize]byte
	var r record
	if _, err = io.ReadFull(f, head[:]); err == nil {
		err = json.Unmarshal(bytes.TrimRight(head[:], "\x00"), &r)
	}
	var n int64
	if err == nil {
		var info os.FileInfo
		if info, err = f.Stat(); err == nil {
			n = info.Size() - headerSize
		}
	}
	if err != nil || n < 0 || r.StoredAt.IsZero() || r.Length != n {
		f.Close()
		return diskEntry{}, errors.New("invalid cache record")
	}
	return diskEntry{f, r}, nil
}

func (d *diskCache) staging() (*os.File, error) {
	return os.CreateTemp(d.stage, "fill-")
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

func (d *diskCache) commit(f *os.File, key string, r record) error {
	if err := writeRecord(f, r); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.Rename(f.Name(), filepath.Join(d.dir, key)); err != nil {
		return err
	}
	d.add(cacheItem{key, r.StoredAt, r.Length + headerSize})
	return d.prune()
}
