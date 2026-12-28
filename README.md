# mvnproxy

mvnproxy is a read-only Maven repository cache for Maven and Gradle builds.
It is designed to keep repeated builds fast without sending every cache miss,
redirect, or rate-limited request to Maven Central.

## How it differs

[Nexus Repository](https://github.com/sonatype/nexus-public) is an artifact
manager with hosted, proxy, and group repositories. [Reposilite](https://github.com/dzikoysk/reposilite)
also supports hosting and proxying Maven repositories. mvnproxy focuses on
caching published content: it does not accept uploads, merge group metadata,
or rewrite upstream files. Its Nexus compatibility is for download clients,
not for the Nexus UI, API, or on-disk data format.

- **Mirror-first Central.** Google’s Central mirror is tried first. A normal
  mirror 404 or 410 is cached, not retried against Central. The two official
  Central hostnames share one cache and cooldown. The requested hostname is
  the origin fetch candidate; mvnproxy does not retry via the other name.
  A redirect from another configured repository to Central enters that same
  resolver, rather than bypassing the mirror or its cache.
- **`Retry-After` circuit breaker.** After an upstream HTTP 429, mvnproxy uses
  `default_cooldown` (30 seconds by default) as a minimum. It honors a longer
  `Retry-After` delay or HTTP date; without a valid header, it uses the
  measured upstream wait if longer. At 100, 200, 400, and subsequent doubling
  thresholds of blocked upstream attempts, the minimum doubles, up to one hour
  from the first 429 in that cooldown. A longer upstream wait is never
  shortened. An eligible independent source or cached response can still
  serve a request, without retrying via an equivalent hostname or another
  egress proxy. Blocked attempts are counted per upstream per proxy process;
  an S3 cache shares the start time and resulting deadline across replicas.
  A 429 caused by the breaker includes `X-Mvnproxy-Circuit-Breaker: open`
  and `X-Mvnproxy-Cooldown-Rejections`, the current window's local count
  including the blocked attempt. These headers are absent on an upstream
  429; both kinds of 429 still include `Retry-After`.
- **Upstream concurrency control.** Each destination has a shared limit for
  in-flight HTTP requests, including response bodies and redirect hops.
  This bounds HTTP/2 requests independently of the TCP connection limit.
- **Streaming cache fills.** Ordinary GETs start receiving data as it is
  downloaded, and concurrent requests for the same file share that transfer.
  Interrupted downloads do not become cache entries.
- **Cache policy based on what changes.** Cached Central releases do not
  expire on a timer, subject to upstream cache directives. Metadata and
  snapshots have a 24-hour default TTL. Expired Central metadata, snapshots,
  and misses are rechecked at the origin only on demand. Operators can opt
  selected artifacts into earlier origin checks.

## Run the OCI image

The image listens on port **8081** and exposes Central at
**`/repository/maven-public/`**, matching the Nexus download URL convention.

```sh
docker run -d --name mvnproxy \
  -p 127.0.0.1:8081:8081 \
  -v mvnproxy-data:/nexus-data \
  ghcr.io/hkwi/mvnproxy:v0.2.0
```

The image runs as UID/GID `200:200` and stores data under `/nexus-data`. If
you use a bind mount instead of a named volume, make it writable by that
user. Use a fresh directory; do not reuse Nexus Repository storage.
GHCR images support Linux amd64 and arm64. The `main` tag follows the
default branch; pushed `v*` Git tags publish images with the matching tag.
Authenticate to GHCR if the package is private.

Point Gradle's Maven repository URL at
`http://127.0.0.1:8081/repository/maven-public/`. For Maven, add this mirror
under `<mirrors>` in `settings.xml`:

```xml
<mirror>
  <id>mvnproxy</id>
  <mirrorOf>central</mirrorOf>
  <url>http://127.0.0.1:8081/repository/maven-public/</url>
</mirror>
```

Both `/repo.maven.apache.org/maven2/` and `/repo1.maven.org/maven2/` are
alternate entrances to the same cache.

To run from source instead, use `go run .`. The native default is
`127.0.0.1:8080`; use `MVNPROXY_LISTEN` or the server config to change it.

## Configure other repositories

Central is built in. Register extra origins in a JSON file; for example,
[origins.example.json](origins.example.json) adds the Gradle Plugin Portal:

```sh
docker run -d --name mvnproxy \
  -p 127.0.0.1:8081:8081 \
  -v mvnproxy-data:/nexus-data \
  --mount "type=bind,src=$PWD/origins.example.json,dst=/etc/mvnproxy/origins.json,readonly" \
  ghcr.io/hkwi/mvnproxy:v0.2.0 -origins /etc/mvnproxy/origins.json
```

A key such as `"origin.example": {"maven_paths":["/maven2/"]}` allows requests
under `/origin.example/maven2/`. Omit `maven_paths` (or use `["/"]`) when
the Maven repository is rooted at the host's `/`. An empty list is invalid.
The proxy checks the upstream path before looking in the cache, including
requests through `mounts`. Paths outside the list return 404.

Use `mirrors` for fetch priority, `same_as` for equivalent hostnames, and
`mounts` for extra client-facing paths. Equivalent hostnames share the same
allowlist, settings, counters, and cache, but an origin fetch still uses the
hostname in the route. An explicit `repo.maven.apache.org` entry replaces
the built-in host options, including its `/maven2/` allowlist. An explicit
mount can claim the built-in Nexus path.

By default, a shared instance's cache identity is based on the
lexicographically first hostname, regardless of where the settings are
defined. To keep the cache while renaming hosts or changing the set of
names, set a unique `instance_id` (a lowercase DNS label) on the shared
settings and keep it unchanged. Adding or changing the ID starts a new
cache namespace but does not affect metric labels.

Use `-config` with [config.example.json](config.example.json) as a starting
point for server-wide options. Without `-config`, `config.json` is read if
present, whether or not `-origins` is supplied. `origin_concurrency` defaults
to 16 in-flight HTTP requests per destination. Origins using the same
mirror share that mirror's limit, and hostnames linked by `same_as` share
the origin destination limit.
`origin_tcp_connections` independently defaults to 2 connections per
destination per transport (one transport per upstream and egress setting).
HTTP/2 can multiplex requests over those connections; HTTP/1.1 is limited
to one active request per connection. `queue_timeout` bounds waiting for
an HTTP request slot, not waiting for a TCP connection.

An explicit `listen` overrides the container default. Add `-check-config`
to validate options without starting a listener. Define origins only in
`-origins`; `-config` is for server-wide settings. Config files containing
`upstreams` or `repositories` are rejected. Register origins by hostname and
use `mounts` for any client paths you want to keep.

For every supported key, see [config.full.example.json](config.full.example.json)
and [origins.full.example.json](origins.full.example.json). To validate them
without starting a listener or contacting an origin:

```sh
mvnproxy -check-config -config config.full.example.json -origins origins.full.example.json
```

### Combined repositories

In `-config`, define combined repositories under `combined`. Each mounts an
ordered list of existing Maven-root mounts at a separate URL. A mirror is not a member.
The first member that serves the release POM owns that GAV. Only a miss
advances discovery to the next member; rate limits and other errors do not.
Once assigned, a missing JAR, module, or checksum does not change the owner.

Assignments survive object eviction and restart under `cache_dir/gav-routes`.
These records are local to each replica, even with the shared S3 object cache.
Changing the ordered member definitions or their path filters starts a new
assignment namespace. Preserve this directory across restarts if you need
stable routing, and budget separately for one small record per discovered GAV.
For metadata, snapshots, and other non-release paths, the combined repository uses
the first member only; it does not merge metadata or resolve version ranges
across members.

### Outbound HTTP proxies

Set `proxies` on an origin in the `-origins` file. It controls how mvnproxy
connects to that origin and its mirrors; it does not set mirror priority.

| Setting | Connection behavior |
| --- | --- |
| Omit `proxies` or set `"proxies": []` | Connect directly (default). |
| `"proxies": ["direct"]` | Connect directly, ignoring proxy environment variables. |
| `"proxies": ["env"]` | Use the standard proxy environment: HTTPS requests use `HTTPS_PROXY` or `https_proxy`. Connect directly if no proxy applies, including destinations matched by `NO_PROXY` or `no_proxy`. |
| `"proxies": ["env:MAVEN_PROXY_URL"]` | Read a fixed proxy URL from the named variable at startup, for example `MAVEN_PROXY_URL=http://proxy.example:8080`. An unset or empty variable is a configuration error. |
| `"proxies": ["http://proxy.example:8080"]` | Use a fixed HTTP proxy. |
| `"proxies": ["https://proxy.example:8443"]` | Use a fixed HTTPS proxy. |

Fixed proxy URLs, including values read with `env:NAME`, must use
`http://` or `https://`. Use no path other than an optional trailing
`/`, and omit query parameters and fragments. Fixed proxies do not consult
`NO_PROXY`.

Multiple entries are tried in order. For example,
`"proxies": ["http://proxy.example:8080", "direct"]` falls back to a direct
connection only if the proxy request fails at the transport level.
An HTTP response, including 404, 429, or 5xx, does not trigger another
egress attempt. Direct fallback is not implied when the list is nonempty.

## Operate the cache

- mvnproxy does not authenticate clients. Keep it bound to localhost, or
  enforce access controls at a reverse proxy when exposing it to remote clients.
- When an origin enters cooldown, the warning `upstream circuit breaker opened`
  records the origin and `resume_at` deadline, even when a fallback succeeds.
  `maven_proxy_upstream_responses_total{code,upstream,origin}` counts actual
  upstream responses, including redirect hops, but not requests skipped
  during cooldown. Hostnames sharing an instance use the same `upstream`
  label, based on the lexicographically first hostname in the group.
  `origin` identifies the mirror or hostname actually contacted.
- For comparison with Nexus Community Edition's Usage Center,
  `maven_proxy_repository_requests_24h` counts client requests to repository
  mounts, including cache hits and failed requests but excluding health,
  metrics, and user request endpoints. The rolling window uses minute buckets and
  resets on restart. With Prometheus history, use
  `increase(maven_proxy_repository_requests_total[24h])` across restarts.
  `maven_proxy_cached_components` counts distinct Maven versions by repository
  and GAV in the disk cache, not individual files. Route aliases share a
  count; metadata does not create a component. Entries written before this
  metric was added have no component identity until rewritten and are
  reported in `maven_proxy_cached_unclassified_objects`. Neither metric
  imposes a usage limit.
- `known_absent` skips operator-defined path patterns. Use `include` and
  `exclude` to keep private coordinates off public sources.
- Redirects to registered hostnames use the destination's cache and mirrors
  and must match its `maven_paths`. Listing an HTTPS delivery host in
  `redirect_origins` gives it its own cache and upstream metrics without
  publishing a client-facing path. Until it is explicitly registered, it uses
  the authorizing origin's proxy and CA settings. Publishing it later can
  reuse cached objects when the origin identity and egress settings match.
  Redirects with query strings require explicit permission and are cached by
  exact URL without using mirrors. Cross-origin redirect decisions are logged
  without paths or query strings.
- Use one cache directory per process. The disk cache evicts old entries by
  write time as it reaches its size or entry limit. Budget extra disk space
  for incomplete downloads in addition to the cache size limit.

### Normal and eager cache policies

Set `normal_cache` and `eager_cache` on an origin in the `-origins` file.
Their TTLs govern on-demand checks, not scheduled polling or disk retention.
A route can reuse a cached hit or miss from the same upstream URL and egress
settings even if another route accessed it as a mirror. Reuse keeps the
original check time and does not replace an origin check required by the
receiving route.

An expired cached hit or miss may be served as `STALE` when revalidation
fails with HTTP 429 or a server error, within `stale_if_error`. Serving it
does not renew its TTL.

| Cached result | `normal_cache` default | `eager_cache` default after origin confirmation |
| --- | --- | --- |
| Metadata | `metadata_ttl`: `24h` | `metadata_ttl`: `5m` |
| Snapshot | `snapshot_ttl`: `24h` | `snapshot_ttl`: `1m` |
| Release hit | `release_ttl`: `168h` unless immutable | Same as normal |
| Miss | `negative_ttl`: `24h` | `negative_ttl`: `5m` |
| Miss in a known published release | `release_negative_ttl`: `48h` | `negative_ttl`: `5m` |

Normal TTLs must be at least `24h`. A cached POM or a fresh version index
listing the release qualifies a miss for the persistent release TTL.
Set `unverified_release_negative_ttl` to persist release misses without that
evidence. `0s` disables the special policy for published releases (falling
back to ordinary caching) or disables caching unverified release misses when
explicitly set for that class. Eager TTLs can be shorter, including `0s`
(check on the next request), but never delay a check past normal expiry.

### Earlier origin checks

Clients can request earlier origin checks at `/eager-checks`.
Registrations are shared by all clients; restrict this endpoint at your
reverse proxy if only some clients should change them.

GET lists registrations; PUT adds one and DELETE removes one, both using
the same JSON body:

```json
{"group_id":"org.example","artifact_id":"widget"}
```

Omit `group_id` to match the artifact ID in any group. Registrations apply
across repositories. With a registration, the next request checks a
mirror-derived metadata hit, snapshot hit, or miss against the origin.
Origin-confirmed results reuse the eager TTL; release hits keep the normal
policy. Adding or removing a registration does not itself trigger a fetch.

Keep `cache_dir` on writable persistent storage to retain registrations in
`eager-checks.json`.

### Shared cache on S3-compatible storage

For multiple mvnproxy replicas, set `s3_cache` in the server JSON. All
replicas should use the same bucket, prefix, and origin/egress configuration,
but each must have its own local `cache_dir`. Use the RustFS load balancer
as the endpoint. The bucket must already exist. The S3 client uses the AWS
credential provider chain (for example, `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`); do not put the credentials in the config file.

```json
{
  "s3_cache": {
    "endpoint": "https://rustfs.example",
    "bucket": "maven-cache",
    "prefix": "shared",
    "region": "us-east-1"
  }
}
```

Give the proxy permissions to read and write objects and distinguish missing
keys from bucket/permission failures. The storage must support byte-range
GET with `If-Match`, and conditional PUT with `If-Match` and
`If-None-Match: *`. This backend uses single-object PUTs. Local size and
entry limits do not limit the bucket: manage shared retention with an S3
bucket lifecycle policy. Cache TTLs still control when mvnproxy rechecks
upstream; they do not control bucket retention.

During transient S3 failures the proxy makes a bounded number of attempts;
`read_timeout` (default `10s`) limits each range operation and
`write_timeout` (default `25s`) limits publication. A failed shared lookup
is not an upstream miss: the proxy can serve a locally retained copy under
the stale-if-error policy or return 503. Negative entries and upstream 429 cooldown deadlines are shared too. Fill
coalescing, upstream connection limits, and the eager-rules file remain local
to each proxy.
