package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
)

const (
	eagerChecksPath = "/admin/eager-checks"
	maxEagerChecks  = 4096
)

type eagerCheck struct {
	GroupID    string `json:"group_id,omitempty"`
	ArtifactID string `json:"artifact_id"`
}

var validCoordinate = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func (r eagerCheck) valid() bool {
	if !validCoordinate.MatchString(r.ArtifactID) {
		return false
	}
	if r.GroupID != "" {
		for _, part := range strings.Split(r.GroupID, ".") {
			if !validCoordinate.MatchString(part) {
				return false
			}
		}
	}
	return len(r.GroupID) <= 1024
}

type eagerCheckRegistry struct {
	mu      sync.RWMutex
	file    string
	staging string
	rules   map[eagerCheck]bool
}

func openEagerCheckRegistry(dir, staging string) (*eagerCheckRegistry, error) {
	reg := &eagerCheckRegistry{file: filepath.Join(dir, "eager-checks.json"), staging: staging, rules: make(map[eagerCheck]bool)}
	f, err := os.Open(reg.file)
	if errors.Is(err, os.ErrNotExist) {
		return reg, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rules []eagerCheck
	if err := decodeOne(io.LimitReader(f, 8*mib), &rules); err != nil {
		return nil, err
	}
	if len(rules) > maxEagerChecks {
		return nil, errEagerCheckLimit
	}
	for _, r := range rules {
		if !r.valid() {
			return nil, fmt.Errorf("invalid eager check for artifact %q", r.ArtifactID)
		}
		reg.rules[r] = true
	}
	return reg, nil
}

func (reg *eagerCheckRegistry) matches(m mavenPath) bool {
	if m.release.groupPath == "" || m.release.artifact == "" {
		return false
	}
	r := eagerCheck{ArtifactID: m.release.artifact}
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	if reg.rules[r] {
		return true
	}
	r.GroupID = m.release.groupID()
	return reg.rules[r]
}

func (reg *eagerCheckRegistry) list() []eagerCheck {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	return sortedEagerChecks(reg.rules)
}

func sortedEagerChecks(rules map[eagerCheck]bool) []eagerCheck {
	out := make([]eagerCheck, 0, len(rules))
	for r := range rules {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.ArtifactID != b.ArtifactID {
			return a.ArtifactID < b.ArtifactID
		}
		return a.GroupID < b.GroupID
	})
	return out
}

var errEagerCheckLimit = errors.New("too many eager checks")

func (reg *eagerCheckRegistry) change(r eagerCheck, add bool) error {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.rules[r] == add {
		return nil
	}
	if add && len(reg.rules) >= maxEagerChecks {
		return errEagerCheckLimit
	}
	next := make(map[eagerCheck]bool, len(reg.rules)+1)
	for rule := range reg.rules {
		if rule != r {
			next[rule] = true
		}
	}
	if add {
		next[r] = true
	}
	f, err := os.CreateTemp(reg.staging, "fill-eager-checks-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := errors.Join(json.NewEncoder(f).Encode(sortedEagerChecks(next)), f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), reg.file); err != nil {
		return err
	}
	reg.rules = next
	return nil
}

func decodeOne(r io.Reader, dest any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(dest); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected data after JSON value")
	}
	return nil
}

func (p *proxy) serveEagerChecks(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if p.adminToken == "" {
		writeFailure(w, failure{status: http.StatusNotFound})
		return
	}
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || subtle.ConstantTimeCompare([]byte(p.adminToken), []byte(token)) != 1 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="maven-cache-admin"`)
		writeFailure(w, failure{status: http.StatusUnauthorized})
		return
	}
	switch req.Method {
	case http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(p.eagerChecks.list()); err != nil {
			p.log.Debug("eager check listing interrupted", "error", err)
		}
	case http.MethodPut, http.MethodDelete:
		var r eagerCheck
		if err := decodeOne(http.MaxBytesReader(w, req.Body, 4096), &r); err != nil || !r.valid() {
			http.Error(w, "invalid eager check", http.StatusBadRequest)
			return
		}
		if err := p.eagerChecks.change(r, req.Method == http.MethodPut); err != nil {
			if errors.Is(err, errEagerCheckLimit) {
				http.Error(w, "eager check limit reached", http.StatusConflict)
				return
			}
			p.log.Error("eager check update failed", "error", err)
			writeFailure(w, failure{status: http.StatusInternalServerError})
			return
		}
		p.log.Info("eager check updated", "method", req.Method, "group_id", r.GroupID, "artifact_id", r.ArtifactID)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeFailure(w, failure{status: http.StatusMethodNotAllowed})
	}
}
