package main

import (
	"container/list"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type negativeEntry struct {
	key        string
	persistent bool
	expired    bool
	absence
}

type absence struct {
	CheckedAt      time.Time `json:"checked_at"`
	Until          time.Time `json:"until"`
	Endpoint       string    `json:"endpoint"`
	Target         string    `json:"target,omitempty"`
	MustRevalidate bool      `json:"must_revalidate,omitempty"`
}

type negativeCache struct {
	mu             sync.Mutex
	dir, staging   string
	log            *slog.Logger
	metrics        *metrics
	limit          int
	items          map[string]*list.Element
	short, durable list.List
	firstExpiry    time.Time
}

func openNegativeCache(c serverConfig, staging string, log *slog.Logger, m *metrics) (*negativeCache, error) {
	n := &negativeCache{
		dir: filepath.Join(c.CacheDir, "negative"), staging: staging, log: log, metrics: m,
		limit: c.MaxNegative, items: make(map[string]*list.Element),
	}
	if err := os.MkdirAll(n.dir, 0700); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(n.dir)
	if err != nil {
		return nil, err
	}
	var live []negativeEntry
	for _, f := range files {
		key := f.Name()
		if len(key) != 64 || !f.Type().IsRegular() {
			continue
		}
		if _, err := hex.DecodeString(key); err != nil {
			continue
		}
		a, err := readNegative(filepath.Join(n.dir, key))
		if err != nil {
			n.log.Warn("negative cache read failed", "key", key, "error", err)
			n.unlink(key)
			continue
		}
		live = append(live, negativeEntry{key: key, persistent: true, absence: a})
	}
	sort.Slice(live, func(i, j int) bool { return live[i].Until.Before(live[j].Until) })
	for _, e := range live {
		n.insert(e)
	}
	return n, nil
}

func readNegative(file string) (absence, error) {
	f, err := os.Open(file)
	if err != nil {
		return absence{}, err
	}
	defer f.Close()
	const maxNegativeRecordSize = 512
	b, err := io.ReadAll(io.LimitReader(f, maxNegativeRecordSize+1))
	if err != nil || len(b) == 0 || len(b) > maxNegativeRecordSize {
		return absence{}, errors.New("invalid negative cache record")
	}
	var a absence
	if err := json.Unmarshal(b, &a); err != nil || a.Until.IsZero() || a.Endpoint == "" {
		return absence{}, errors.New("invalid negative cache record")
	}
	return a, nil
}

func (n *negativeCache) contains(key string, now time.Time) bool {
	a := n.lookup(key, now, false)
	return now.Before(a.Until)
}

func (n *negativeCache) peek(key string) absence {
	n.mu.Lock()
	defer n.mu.Unlock()
	if e := n.items[key]; e != nil {
		return e.Value.(negativeEntry).absence
	}
	return absence{}
}

func (n *negativeCache) lookup(key string, now time.Time, retainExpired bool) absence {
	n.mu.Lock()
	defer n.mu.Unlock()
	e := n.items[key]
	if e == nil {
		return absence{}
	}
	cur := e.Value.(negativeEntry)
	if now.Before(cur.Until) {
		n.queue(cur.persistent).MoveToFront(e)
		return cur.absence
	}
	if !cur.expired {
		n.metrics.negativeExpired.Add(1)
		cur.expired = true
		e.Value = cur
	}
	if !retainExpired {
		n.remove(e)
	}
	return cur.absence
}

func (n *negativeCache) store(key string, a absence, persistent bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if e := n.items[key]; e != nil {
		n.remove(e)
	}
	if persistent {
		if err := n.write(key, a); err != nil {
			n.log.Warn("negative cache persistence failed", "key", key, "error", err)
			persistent = false
		} else {
			n.metrics.negativeDurable.Add(1)
		}
	}
	n.insert(negativeEntry{key: key, persistent: persistent, absence: a})
}

func (n *negativeCache) forget(key string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if e := n.items[key]; e != nil {
		n.remove(e)
	}
}

func (n *negativeCache) insert(value negativeEntry) {
	n.items[value.key] = n.queue(value.persistent).PushFront(value)
	n.trackExpiry(value.Until)
	if len(n.items) > n.limit {
		n.expire(time.Now())
	}
	if len(n.items) > n.limit {
		victim := n.short.Back()
		if victim == nil {
			victim = n.durable.Back()
		}
		n.metrics.negativeEvicted.Add(1)
		n.remove(victim)
	}
}

func (n *negativeCache) trackExpiry(until time.Time) {
	if n.firstExpiry.IsZero() || until.Before(n.firstExpiry) {
		n.firstExpiry = until
	}
}

func (n *negativeCache) expire(now time.Time) {
	if n.firstExpiry.IsZero() || now.Before(n.firstExpiry) {
		return
	}
	n.firstExpiry = time.Time{}
	for _, e := range n.items {
		cur := e.Value.(negativeEntry)
		if now.Before(cur.Until) {
			n.trackExpiry(cur.Until)
			continue
		}
		if !cur.expired {
			n.metrics.negativeExpired.Add(1)
		}
		n.remove(e)
	}
}

func (n *negativeCache) queue(persistent bool) *list.List {
	if persistent {
		return &n.durable
	}
	return &n.short
}

func (n *negativeCache) remove(e *list.Element) {
	cur := e.Value.(negativeEntry)
	delete(n.items, cur.key)
	n.queue(cur.persistent).Remove(e)
	if cur.persistent {
		n.unlink(cur.key)
	}
}

func (n *negativeCache) unlink(key string) {
	if err := os.Remove(filepath.Join(n.dir, key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		n.log.Warn("negative cache removal failed", "key", key, "error", err)
	}
}

func (n *negativeCache) write(key string, a absence) error {
	f, err := os.CreateTemp(n.staging, "fill-negative-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	writeErr := json.NewEncoder(f).Encode(a)
	if err = errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(n.dir, key))
}
