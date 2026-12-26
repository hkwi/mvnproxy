package main

import (
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
)

type urlMountKey struct {
	origin, prefix string
}

type urlMount struct {
	urlMountKey
	mountTarget
}

type mountTarget struct {
	repository string
	aliasOnly  bool
}

type repositoryURLs []urlMount

type redirectedObject struct {
	repository, path string
	hops             int
	aliasOnly        bool
}

func makeMountKey(raw string) (urlMountKey, error) {
	base, err := endpoint(raw, false)
	if err != nil || base.RawPath != "" {
		return urlMountKey{}, errors.New("invalid repository source URL")
	}
	return mountKey(base), nil
}

func mountKey(base *url.URL) urlMountKey {
	return urlMountKey{origin(base), strings.TrimRight(base.Path, "/") + "/"}
}

func compileRepositoryURLs(c config) (repositoryURLs, error) {
	implicit := make(map[urlMountKey]mountTarget)
	explicit := make(map[urlMountKey]string)
	addImplicit := func(raw, repo string, alias bool) error {
		key, err := makeMountKey(raw)
		if err != nil {
			return err
		}
		same, exists := implicit[key]
		if exists && same.repository != repo {
			repo = ""
		}
		implicit[key] = mountTarget{repo, alias || same.aliasOnly}
		return nil
	}
	for name, repo := range c.Repositories {
		for _, source := range repo.Upstreams {
			up := c.Upstreams[source]
			urls, err := up.orderedSourceURLs()
			if err != nil {
				return nil, fmt.Errorf("upstream %q: %w", source, err)
			}
			for _, entry := range urls {
				if up.host != "" && !entry.Origin {
					continue
				}
				if err := addImplicit(entry.URL, name, false); err != nil {
					return nil, fmt.Errorf("upstream %q: %w", source, err)
				}
				for _, alias := range entry.Aliases {
					if err := addImplicit(alias, name, true); err != nil {
						return nil, fmt.Errorf("upstream %q alias: %w", source, err)
					}
				}
			}
		}
		for _, raw := range repo.LegacySourceURLs {
			key, err := makeMountKey(raw)
			if err != nil {
				return nil, fmt.Errorf("repository %q: %w", name, err)
			}
			if other, exists := explicit[key]; exists && other != name {
				return nil, fmt.Errorf("repository URL %q is claimed by %q and %q", raw, name, other)
			}
			explicit[key] = name
		}
	}
	for key, name := range explicit {
		target := implicit[key]
		target.repository = name
		implicit[key] = target
	}
	var mounts repositoryURLs
	for key, target := range implicit {
		mounts = append(mounts, urlMount{key, target})
	}
	sort.Slice(mounts, func(i, j int) bool { return len(mounts[i].prefix) > len(mounts[j].prefix) })
	return mounts, nil
}

func (mounts repositoryURLs) lookup(target *url.URL) (*redirectedObject, bool) {
	dest := origin(target)
	for _, mount := range mounts {
		after, match := strings.CutPrefix(target.Path, mount.prefix)
		if mount.origin != dest || !match {
			continue
		}
		if mount.repository == "" || target.RawPath != "" || target.RawQuery != "" ||
			target.ForceQuery || !validPath(after) {
			return nil, true
		}
		return &redirectedObject{repository: mount.repository, path: after, aliasOnly: mount.aliasOnly}, true
	}
	return nil, false
}
