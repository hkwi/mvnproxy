package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const pinReleaseGAV = "pin-release-gav"

type combinedRepositoryConfig struct {
	Members []string `json:"members"`
	Routing string   `json:"routing"`
}

type combinedRepository struct {
	prefix, scope string
	members       []clientMount

	mu       sync.Mutex
	searches map[string]*gavSearch
}

type gavSearch struct {
	done  chan struct{}
	users int
	selection
}

type selection struct {
	member int
	pom    *fill
	entry  diskEntry
	label  string
	failure
}

func compileCombinedRepositories(cfg map[string]combinedRepositoryConfig, mounts clientMounts) ([]*combinedRepository, error) {
	var repos []*combinedRepository
	for raw, options := range cfg {
		prefix, ok := directoryPrefix(raw)
		first, _, _ := strings.Cut(strings.TrimPrefix(prefix, "/"), "/")
		if !ok || prefix == "/" || reservedMount(first) {
			return nil, fmt.Errorf("invalid combined repository mount %q", raw)
		}
		if len(options.Members) == 0 || (options.Routing != "" && options.Routing != pinReleaseGAV) {
			return nil, fmt.Errorf("combined repository %q: expected members and routing %q", raw, pinReleaseGAV)
		}
		for _, repo := range repos {
			if overlappingMounts(repo.prefix, prefix) {
				return nil, fmt.Errorf("combined repository %q overlaps combined mount %q", raw, repo.prefix)
			}
		}
		for _, mount := range mounts {
			if overlappingMounts(mount.prefix, prefix) {
				return nil, fmt.Errorf("combined repository %q overlaps origin mount %q", raw, mount.prefix)
			}
		}
		repo := &combinedRepository{prefix: prefix, searches: make(map[string]*gavSearch)}
		// Keep the on-disk route keys stable across the configuration rename.
		scope := []string{"virtual-release-v1", prefix}
		seen := make(map[string]bool)
		for _, rawMember := range options.Members {
			member, ok := directoryPrefix(rawMember)
			i := slices.IndexFunc(mounts, func(m clientMount) bool { return m.prefix == member })
			if !ok || i < 0 {
				return nil, fmt.Errorf("combined repository %q: member %q is not an origin mount", raw, rawMember)
			}
			m := mounts[i]
			r := m.target.resolver
			if !slices.Contains(r.mavenPaths, m.objectPrefix) {
				return nil, fmt.Errorf("combined repository %q: member %q must mount an exact Maven root", raw, rawMember)
			}
			id := r.objectKey(m.objectPrefix)
			if seen[id] {
				return nil, fmt.Errorf("combined repository %q: duplicate member repository %q", raw, rawMember)
			}
			seen[id] = true
			repo.members = append(repo.members, m)
			scope = append(scope, id, m.target.name)
			scope = append(scope, strconv.Itoa(len(r.mavenPaths)))
			scope = append(scope, r.mavenPaths...)
			for _, rules := range [][]*regexp.Regexp{r.include, r.exclude, r.absent} {
				scope = append(scope, strconv.Itoa(len(rules)))
				for _, rule := range rules {
					scope = append(scope, digest(rule.String()))
				}
			}
		}
		repo.scope = digest(strings.Join(scope, "\x00"))
		repos = append(repos, repo)
	}
	return repos, nil
}

func overlappingMounts(a, b string) bool {
	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}

func (p *proxy) lookupCombined(path string) (*combinedRepository, string) {
	for _, repo := range p.combinedRepositories {
		if relative, ok := strings.CutPrefix(path, repo.prefix); ok {
			return repo, relative
		}
	}
	return nil, ""
}

func mountObject(m clientMount, relative string) originObject {
	return originObject{host: m.target, path: m.objectPrefix + relative}
}

func (p *proxy) serveCombined(w http.ResponseWriter, req *http.Request, repo *combinedRepository, object string) {
	m := classifyMavenPath(object)
	if m.kind != mavenRelease {
		p.serveOrigin(w, req, mountObject(repo.members[0], object))
		return
	}
	pom := m.release.pomPath()
	selected := p.selectGAV(req.Context(), repo, pom, object == pom)
	if selected.status != 0 {
		p.metrics.requests.Add(1)
		p.replyFailure(w, selected.failure)
		return
	}
	if selected.pom != nil {
		defer selected.pom.release()
		p.metrics.requests.Add(1)
		serveEntry(w, req, object, selected.entry, selected.label)
		return
	}
	p.serveOrigin(w, req, mountObject(repo.members[selected.member], object))
}

func (p *proxy) selectGAV(ctx context.Context, repo *combinedRepository, pom string, wantPOM bool) selection {
	key := digest(pom)
	repo.mu.Lock()
	search := repo.searches[key]
	leader := search == nil
	if leader {
		search = &gavSearch{done: make(chan struct{})}
		repo.searches[key] = search
	}
	search.users++
	repo.mu.Unlock()
	defer func() {
		repo.mu.Lock()
		defer repo.mu.Unlock()
		search.users--
		if search.users == 0 {
			delete(repo.searches, key)
			if search.pom != nil {
				search.pom.release()
			}
		}
	}()

	if leader {
		resolveCtx, cancel := context.WithTimeout(p.ctx, time.Duration(p.FetchTimeout))
		search.selection = p.discoverGAV(resolveCtx, repo, key, pom)
		cancel()
		close(search.done)
	}
	select {
	case <-ctx.Done():
		return selection{failure: failure{status: http.StatusGatewayTimeout}}
	case <-search.done:
		selected := search.selection
		if wantPOM && selected.pom != nil {
			selected.pom.retain()
		} else {
			selected.pom = nil
		}
		return selected
	}
}

func (p *proxy) discoverGAV(ctx context.Context, repo *combinedRepository, key, pom string) selection {
	file := filepath.Join(p.combinedRouteDir(), repo.scope, key[:2], key[2:])
	member, err := readGAVRoute(file, len(repo.members))
	switch {
	case err == nil:
		return selection{member: member}
	case !errors.Is(err, os.ErrNotExist):
		return p.gavStorageFailure(repo, key, err)
	}
	for i, m := range repo.members {
		if ctx.Err() != nil {
			return selection{failure: failure{status: http.StatusGatewayTimeout}}
		}
		target := mountObject(m, pom)
		r := target.host.resolver
		if root, ok := r.matchMavenRoot(target.path); !ok || root != m.objectPrefix || !validPath(target.path) ||
			!r.includes(target.path) || matches(r.absent, target.path) {
			continue
		}
		f, joined := p.join(target)
		if f == nil {
			return selection{failure: failure{status: http.StatusServiceUnavailable}}
		}
		state := awaitGAVProbe(ctx, f)
		if state.failure.status != 0 {
			f.release()
			if state.failure.status == http.StatusNotFound && !state.failure.stale {
				continue
			}
			return selection{failure: state.failure}
		}
		if err := writeGAVRoute(file, p.cache.stage, i); err != nil {
			f.release()
			return p.gavStorageFailure(repo, key, err)
		}
		p.log.Debug("combined repository GAV pinned", "mount", repo.prefix, "member", m.prefix, "pom", pom)
		label := state.label
		if label == "" {
			label = "MISS"
			if joined {
				label = "COALESCED"
			}
		}
		return selection{member: i, pom: f, entry: diskEntry{state.file, state.meta}, label: label}
	}
	return selection{failure: failure{status: http.StatusNotFound}}
}

func awaitGAVProbe(ctx context.Context, f *fill) fillState {
	for ctx.Err() == nil {
		state := f.state()
		if state.forward != nil {
			if deadline, ok := ctx.Deadline(); !ok || state.forwardBefore.Before(deadline) {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, state.forwardBefore)
				defer cancel()
			}
			f = state.forward
			continue
		}
		if state.done {
			return state
		}
		select {
		case <-ctx.Done():
		case <-state.changed:
		}
	}
	return fillState{failure: failure{status: http.StatusGatewayTimeout}}
}

func (p *proxy) combinedRouteDir() string {
	return filepath.Join(p.CacheDir, "gav-routes")
}

func (p *proxy) gavStorageFailure(repo *combinedRepository, key string, err error) selection {
	p.log.Error("combined repository GAV route storage failed", "mount", repo.prefix, "key", key, "error", err)
	return selection{failure: failure{status: http.StatusServiceUnavailable}}
}

func readGAVRoute(path string, members int) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 32))
	if err != nil {
		return 0, err
	}
	member, err := strconv.Atoi(string(data))
	if err != nil || member < 0 || member >= members {
		return 0, errors.New("invalid GAV route record")
	}
	return member, nil
}

func writeGAVRoute(path, staging string, member int) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(staging, "fill-gav-route-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := io.WriteString(f, strconv.Itoa(member))
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
