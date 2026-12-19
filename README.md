# torrent-client

A small libtorrent client that can run in metadata-sniffing mode or download mode. It includes an optional, versioned management API and a separate-process `torrentctl` client for one running instance.

## Run

Install the declared dependencies and view the compatible startup flags:

```console
uv sync
uv run torrent-client --help
```

Existing startup torrent arguments remain supported and switch the process into download mode:

```console
uv run torrent-client --save-path ./downloads 'magnet:?xt=urn:btih:...'
```

The BitTorrent peer listener is configured by `--listen-interface` and `--port`. It is separate from the HTTP management listener described below.

## Enable management HTTP

The management HTTP listener is enabled on loopback by default: `127.0.0.1:8080`. A single instance started with no configuration is immediately usable from the local CLI (`torrentctl status`, `torrentctl list`, ...) and from any other local process.

To disable the listener entirely, set the port to `0`:

```console
export MANAGEMENT_PORT=0
uv run torrent-client
```

For multiple instances on the same host, pick a different management port for each one so the sockets do not collide — a port conflict fails loudly with a hint to choose another management port, it never silently falls back:

```console
# instance A
MANAGEMENT_PORT=8080 uv run torrent-client

# instance B
MANAGEMENT_PORT=8081 uv run torrent-client
```

The default bind is `127.0.0.1`; this is a loopback address that is only reachable from the host itself (including other processes on the host, and containers that share its network namespace via `network_mode: host`). The BitTorrent peer listener (`--listen-interface` / `--port`) is unrelated — it accepts remote peers from the internet; the management listener does not.

Remote (non-loopback) binds are rejected unless both `--management-allow-remote` and a non-empty `MANAGEMENT_TOKEN` are supplied. The safe way to expose management beyond the host is to leave the loopback listener in place and put an authenticated TLS reverse proxy in front of it. Bearer tokens sent over plain HTTP can be intercepted. Do not reuse the public BitTorrent port or publish the management port directly to the internet.

`MANAGEMENT_INSTANCE_ID` defaults to the hostname and appears in every successful API response so an external aggregator can distinguish instances.

Enabled listeners allow at most 16 active HTTP connections. A request has three seconds to complete its headers and five seconds to complete its POST body; incomplete requests are disconnected, and excess connections are closed. These are absolute deadlines, including clients that send data slowly in small pieces.

Supported environment settings are:

| Setting | Default | Meaning |
| --- | --- | --- |
| `MANAGEMENT_HOST` | `127.0.0.1` | HTTP bind address; loopback recommended. IPv6 literals (e.g. `::1`) are supported when the platform has an IPv6 stack. |
| `MANAGEMENT_PORT` | `8080` | HTTP port; `0` disables management |
| `MANAGEMENT_TOKEN` | empty | Bearer secret, optional on loopback, required for non-loopback |
| `MANAGEMENT_INSTANCE_ID` | hostname | Stable operator-selected instance identity |

## Sniff-mode scheduler

When running in sniff mode (the default, no command-line torrents), the process uses incoming DHT `announce_peer`, `get_peers` and BEP 51 samples and opportunistically fetches metadata to cache as `.torrent` files. A bounded scheduler sits between the announce alert and `session.async_add_torrent` so a burst of unique hashes cannot saturate the libtorrent session or the metadata persistence pipeline.

The scheduler is disabled in download mode. The `.torrent` cache, `TORRENTS` TTL, `LIVE_HANDLES`, and the session upload/download rate flags all continue to work unchanged.

Supported scheduler environment settings:

| Setting | Default | Meaning |
| --- | --- | --- |
| `SNIFF_MAX_QUEUE` | `256` | Maximum candidates waiting for an in-flight slot |
| `SNIFF_MAX_IN_FLIGHT` | `16` | Maximum concurrent metadata acquisitions |
| `SNIFF_MAX_STARTS_PER_SECOND` | `4.0` | Maximum new acquisitions started per rate window |
| `SNIFF_START_RATE_WINDOW` | `1.0` | Rate window in seconds |
| `SNIFF_ACQUISITION_TIMEOUT` | `60.0` | Seconds before an in-flight acquisition (with handle) is timed out |
| `SNIFF_NO_HANDLE_HARD_TIMEOUT` | `3600.0` | Seconds before a no-handle in-flight candidate gives up. See "Capability gap" below. |
| `SNIFF_QUEUE_WAIT_TIMEOUT` | `120.0` | Seconds a candidate may wait in queue before cooldown |
| `SNIFF_PERSIST_TIMEOUT` | `600.0` | Seconds a PERSISTING candidate waits before recovery timeout |
| `SNIFF_COOLDOWN_BASE` | `30.0` | Initial retry delay after failure (seconds) |
| `SNIFF_COOLDOWN_MAX` | `3600.0` | Maximum retry delay (seconds) |
| `SNIFF_COOLDOWN_MULTIPLIER` | `2.0` | Exponential backoff multiplier |
| `SNIFF_COOLDOWN_JITTER` | `0.25` | ±fraction of random jitter applied to each delay |
| `SNIFF_MAX_COOLDOWNS` | `4096` | Maximum distinct hashes tracked in cooldown registry |
| `SNIFF_COOLDOWN_TTL` | `7200.0` | Seconds before a cooldown entry expires |
| `SNIFF_DIAGNOSTICS_INTERVAL` | `60.0` | Seconds between aggregate log lines |
| `SNIFF_DISTINCT_HASH_BUDGET` | `256` | Distinct hash tracking budget per diagnostics window |
| `SNIFF_MAX_CANDIDATES` | `8192` | Total cap on scheduler candidate records (queued + in-flight + cooldown) |
| `SNIFF_QUEUE_DROP_COOLDOWN` | `30.0` | Seconds of bounded overload suppression after a queue-full drop |

The scheduler limits in the table above must be positive. Invalid values fail fast at startup with a clear error message.

### Deployment and coordination

1. Deploy torrent-web first. Run `python app.py --init-db` there using its configured database to create the lease table. Existing torrent rows are retained.
2. Use a separate persistent `TORRENT_DIR` per client (Compose mounts /app/torrent). Keep `TORRENT_STORAGE_ENDPOINT` pointed at the single-item URL ending in /api/torrents. The client appends /exists and /bulk. A failed existence check allows local scheduling. Bulk failures retry individually with delays from 2 to 2048 seconds. Monitor outbox.sqlite3 disk usage during outages. Old cache entries remain until normal cleanup.
3. Optional coordinated mode requires the same strong `TORRENT_CLAIM_TOKEN` in both services over HTTPS. With no token the client uses existence checks only. With a token, lease errors block new remote work. Only promoted tasks claim a slot. Claims last 240 seconds and renewal starts after 90 seconds. Without confirmation the client expires active work at 225 seconds. A crash can delay rediscovery until lease expiry.
4. `SNIFF_SAMPLE_INTERVAL` sets BEP 51 request spacing (15 seconds by default, 5 minimum, 0 disables). Check bandwidth when enabling on multiple hosts. Restore previous resource limits with SNIFF_MAX_IN_FLIGHT=4 and SNIFF_MAX_STARTS_PER_SECOND=1. Do not delete the outbox when rolling back.

### Storage and recovery

Use `OUTBOX_MAX_RECORDS` (50000), `OUTBOX_MAX_BYTES` (2 GiB of payload plus metadata) and `OUTBOX_MIN_FREE_BYTES` (1 GiB reserve). Configure sizes in bytes. Leave additional room for SQLite indexes, journal and high-water file size. Admission pauses at `OUTBOX_HIGH_WATERMARK` (0.8) and resumes at `OUTBOX_LOW_WATERMARK` (0.5) when the disk reserve is available. The indexed torrent cache has a separate `TORRENT_CACHE_MAX_BYTES` budget (4 GiB). Setting it to zero disables new cache writes, including local storage writes.

Inspect `SELECT state,count(*) FROM pending GROUP BY state` in outbox.sqlite3. Connection failures and HTTP 5xx keep retrying. Individual 400, 413 and 422 responses or repeated invalid acknowledgements (`OUTBOX_MAX_ATTEMPTS`, default 20 total attempts) quarantine records as dead. These still consume capacity. After fixing the cause, stop the client, back up the database and reset only affected rows to state='ready', attempts=0, due=0. An acked record awaiting local cache repair will not be uploaded again.

SIGTERM initiates a bounded drain. An exception or heartbeat overdue by more than 120 seconds in a supervised worker triggers a nonzero exit. Use a restart policy as in Compose. Check unfinished_metadata on shutdown. A forced kill can lose work still in memory.

`SNIFF_TRAVERSAL_HOPS` defaults to 3 (range 0–8). `SNIFF_AUTO_TUNE=0` disables automatic tuning. Run `PYTHONPATH=. python tests/soak.py 90` on Linux for a synthetic load with virtual scheduler time, real SQLite and a live history thread.

### Active discovery and the local report

Use one writable TORRENT_DIR per process. The discovery.sqlite3 database and the upload outbox are separate. Back up live SQLite databases using SQLite backup tools. The discovery database contains public DHT contact addresses and observed hashes. Restrict access to the directory. A discovery DB failure at startup falls back to memory until restart. The history worker rolls back a failed SQLite command and backs off for one second. The outbox still requires writable persistent storage.

| Setting | Default | Behavior |
| --- | --- | --- |
| SNIFF_NODE_LIMIT | 50000 | Trim least recently seen contacts each minute. Remove contacts after seven days without sightings. |
| SNIFF_SAMPLE_INTERVAL | 15 | Initial global spacing in seconds, minimum 5. Zero disables active sampling. |
| SNIFF_SAMPLE_CONCURRENCY | 4 | Pending requests across both families, clamped to 1–16. |
| SNIFF_SAMPLE_TIMEOUT | 20 | Request timeout in seconds, minimum 5. Per-node retry backoff is independent. |
| SNIFF_IPV6 | 0 | Set to 1 to add IPv6 to the sniff-mode wildcard listener. Explicit bindings are retained. Check firewall and UDP reachability for each family. |
| SNIFF_COORDINATE_REGIONS | 1 | Requires active sampling, remote storage and TORRENT_CLAIM_TOKEN. Run the server schema initialization first to create discovery_workers. |
| SNIFF_AUTO_TUNE | 1 | Set to 0 for fixed request spacing and the baseline exploration mix. Per-node cooldowns always apply. |

Bootstrap reads the actual local IDs for active address families. Every sample targets a least-recently visited prefix, with randomness in the other 152 bits. A target influences returned neighbors. It does not select the responding node's sample. Selection rotates through quality, new contacts, less sampled regions and random exploration in a 40/30/20/10 mix. A ten-outcome window slows sampling below 30% response rate and shortens spacing above 70% with novel results. Load pressure takes precedence. Spacing stays between five seconds and four times the configured base. No host bandwidth counter is read.

With coordination, workers renew assignments every 30 seconds. After 90 seconds without an assignment they explore independently. Existing claim checks still apply before acquiring metadata. A region is a target preference, not an exclusive partition of hashes.

Run this read-only report inside the client container or from the project directory.

```sh
uv run python discovery.py --hours 24
```

The report includes 30 days of UTC hourly counters at most. The current hour may be partial. Hourly data starts at the first diagnostics window. Compare requests, responses, samples, locally novel samples, metadata acquired and confirmed created rows. These may cross hour boundaries. Local novelty uses up to 250000 hashes over 24 hours. Targets and responding regions are separate lifetime counts. The observations table retains up to 250000 local records for seven days since last observation. It stores the initial source and up to 32 distinct peer tags per hash. Recent announcements get a priority boost for ten minutes. The likely_recent flag uses a burst of at least two peer endpoints within ten minutes of first sighting. A supplied creation date must also be within the past 24 hours. This cannot prove publication time.

For confirmed uploads, the trend groups created/(created+skipped) by UTC outbox insertion hour. With no cohort history it uses created/acquired. It compares these rates over the last three complete hours with the preceding 21. It needs all three recent and at least 12 older populated hours, at least 50 acquisitions per period, and at least ten older inserts. Under half the previous yield shifts the quality slots to exploration. High delivery failures or queue drops flag backpressure instead. Inspect sniff-network, sniff-storage and sniff-trend together. Overload slows sampling until recovery. Changes do not raise the metadata concurrency limit.

### Diagnostics

Every `SNIFF_DIAGNOSTICS_INTERVAL` seconds, the alert loop logs a single aggregate line prefixed with `sniff-scheduler`. Each field is a per-window counter:

```
sniff-scheduler announce_peer_received=142 announce_peer_invalid=0
  distinct_hashes=97 hash_set_saturated=false hash_overflow=0
  skip_cached_file=18 skip_pending=0 skip_in_flight=12 skip_persisting=3
  skip_cooldown=7 skip_known_to_session=5
  drop_queue_full=0 admitted_queued=0 admitted_started=97
  add_started=97 add_failed_sync=0 add_failed_async=1 invalid_handle_alert=1
  metadata_success=95 metadata_missing=0 metadata_timeout=1 late_alert_ignored=0
  persist_success=94 persist_failure=1 persist_queue_full=0
  queue_wait_timeouts=0 queue_evictions=0
  cooldown_entries_recorded=3 cooldown_entries_evicted=0
  queued=0 in_flight=3 persisting=1 cooldowns=2
```

Info-hashes are never included in the periodic `sniff-scheduler` diagnostic line or used as metric labels. All scheduler logging in the sniff path is hash-agnostic. Other operational log lines in the process (e.g. `persist_torrent_metadata` success/failure, resume data failures) are also hash-free in sniff mode; any per-hash log lines come from non-sniff paths (download-mode resume data, management API) and are not emitted during pure sniff-mode operation.

The legacy `announce_peer_received` field counts candidates reaching the scheduler across all sources, after any remote filtering. Native incoming alerts supply the announcing IP and effective port. Public endpoints are retained for at most 180 seconds. Queue priority favors multiple peers, then announces, BEP 51 and lookups. Waiting increases priority.

`avg_acquisition_ms` covers successful acquisitions. `timeout_ratio` is timeouts divided by successes, missing metadata and timeouts in the window. Remote `persist_success` means durable SQLite enqueue. Use `sniff-storage` for confirmed `created`, `skipped`, `duplicate_ratio`, failed attempts, lookup skips, overload drops, lookup errors and busy leases.

These counters are the supported way to attribute sniff-mode load. To measure a baseline:

1. Start the process in sniff mode with the default configuration.
2. Let it run for at least `SNIFF_DIAGNOSTICS_INTERVAL` seconds.
3. Collect consecutive `sniff-scheduler` log lines.
4. Compare `add_started` (including promoted tasks), `metadata_success`, and confirmed `created` per hour against host RX/TX. No DHT counter measures network bytes.
5. If a specific host/container network cap is required, enforce it at the deployment layer (cgroup, iptables, orchestrator limit). The scheduler does not measure or enforce total NIC bytes.

Report any measured baseline only if actually measured; otherwise document that the production cause of high traffic remains unproven and reproduce with the diagnostic counters above. **No production traffic measurement was performed as part of this PR**; the counters and baseline procedure are the mechanism by which an operator can measure their own deployment.

### Throughput tradeoffs

- Lower `SNIFF_MAX_IN_FLIGHT` reduces concurrent metadata traffic but increases queue wait time and the chance of `queue_wait_timeouts`.
- Higher `SNIFF_MAX_STARTS_PER_SECOND` admits bursts at the cost of more simultaneous metadata connections.
- Shorter `SNIFF_ACQUISITION_TIMEOUT` frees slots faster but may abort acquisitions that would have succeeded on a slower network.
- Overload drops (queue full) apply a short bounded cooldown (`SNIFF_QUEUE_DROP_COOLDOWN`, default 30 s) so the same hash does not immediately re-announce and hit the full queue again. This is deliberately shorter than the acquisition-failure cooldown; repeated drops for the same hash compound via the normal backoff curve on subsequent failures.

### Restart and cache cleanup

The scheduler's queue, in-flight set, and cooldown registry are in-memory only. A process restart clears them. The authoritative durable signal is the `.torrent` cache file in `TORRENT_DIR`: any hash whose cache file exists is skipped before the scheduler is consulted, even across restarts. Daily cache cleanup (`cleanup_old_cache_files`, default 7 days) removes files older than the configured threshold; hashes whose cache was deleted become eligible for reacquisition, subject to the usual scheduler bounds.

### Capability gap: management provenance without request identity

libtorrent's Python bindings do not expose per-request identifiers on `add_torrent_params`. This limitation affects not only the scheduler's ability to distinguish stale alerts (documented above) but also the ability to distinguish management-origin adds from stale scheduler alerts when both happen for the same info_hash.

**Best-effort protocol:** the scheduler uses a counter (`MANAGEMENT_ORIGIN_ADDS`) to track pending management calls per hash. Combined with the scheduler's state (active vs historical), this correctly handles the favorable ordering where the management alert arrives before any stale scheduler alert. When the ordering is unfavorable (a stale scheduler alert arrives first), the counter is consumed by the stale alert, and the real management alert is misidentified as a stale scheduler alert.

**This is a known limitation**, not a bug. The test `test_old_scheduler_alert_before_management_alert_limitation` documents the actual best-effort behavior. Fully solving this would require libtorrent to expose per-request identifiers or a cancel API (not available in libtorrent 2.0.11).

### Capability gap: libtorrent cannot identify/cancel submitted adds — design decision required

libtorrent's Python bindings do not expose a per-request identifier on `add_torrent_params`, and do not expose an API to cancel a submitted `async_add_torrent` request before its `add_torrent_alert` arrives. This is a hard API limitation, not a workaround-able bug.

**Consequence:** the scheduler cannot reliably distinguish a stale `add_torrent_alert` (for a previous attempt that has since timed out) from a new `add_torrent_alert` (for the current attempt) when the candidate has no registered handle yet. After the hard timeout fires and the scheduler releases the slot, a delayed valid alert from the OLD request will be accepted by `on_add_started` as the NEW attempt (the candidate is `IN_FLIGHT` with no handle).

**This means the physical concurrency bound cannot be made strict while also allowing recovery from lost alerts.** These two properties are in tension when libtorrent cannot identify or cancel a request. You must choose one:

**Option A (current default): Weaken the strict bound.**
- The scheduler releases the slot on hard timeout (`SNIFF_NO_HANDLE_HARD_TIMEOUT`, default 3600s), accepting that physical concurrency may exceed `SNIFF_MAX_IN_FLIGHT` during the race window where a stale alert arrives.
- This allows recovery from lost alerts but admits a brief over-capacity window.
- **Requires human owner's explicit approval to weaken the strict-bound acceptance criterion in T0TW-9.**

**Option B: Strict bound, no recovery from lost alerts.**
- The scheduler keeps the slot occupied indefinitely (or for a very long time) until the alert arrives or the process restarts.
- If the alert is genuinely lost, the slot is stuck forever.
- This preserves the strict bound but loses recovery capability.

**Option C (requires libtorrent enhancement):** If libtorrent adds per-request identifiers or a cancel API, the scheduler can implement strict identity validation and both properties can be achieved simultaneously. This is a feature request, not available in libtorrent 2.0.11.

**Current implementation: Option A** with `SNIFF_NO_HANDLE_HARD_TIMEOUT=3600.0` default. The conservative hard timeout limits (but does not eliminate) the race window. Operators who prefer Option B can set `SNIFF_NO_HANDLE_HARD_TIMEOUT` to a very large value. Operators who need strict bounds AND recovery must wait for libtorrent enhancement (Option C) or accept that one property must give.

**This is a design decision, not a technical completion.** The PR documents the trade-off and defaults to Option A, but the human owner must explicitly approve weakening the strict-bound acceptance criterion. The scheduler will not claim technical completion of the strict-bound requirement until this decision is made and documented.

### Hourly / daily budget policy

The scheduler does not enforce a byte budget itself; the counters above provide the inputs an operator needs to enforce one at the deployment layer. A concrete policy proposal for a future extension:

- **Measurement point.** Use host / container network counters: `ip -s link` on the host NIC, or the orchestrator's pod/container network accounting (Kubernetes `container_network_receive_bytes_total` / `container_network_transmit_bytes_total` via cAdvisor, or the cloud provider's per-instance network metrics). cgroup v2 does not currently expose per-cgroup network byte counters — `io.stat` measures block I/O and `memory.current` measures memory, neither of which is network traffic. Do not derive bytes from `announce_peer_received` or `admitted_started`.
- **Window.** Rolling 1-hour and 24-hour windows evaluated in the alert loop's diagnostics tick. The scheduler records `admitted_started` per window; the deployment layer records bytes per window.
- **Stopping new starts.** When the rolling window exceeds the configured budget, a future flag could set `SNIFF_MAX_STARTS_PER_SECOND=0` and let in-flight acquisitions finish naturally. In-flight tasks at that point are **not** aborted: they complete normally and their results are still persisted.
- **Restart continuity.** Budget counters are not durable. After restart, the window resets. The `.torrent` cache continues to suppress reacquisition of cached hashes regardless of budget.
- **Overage recording.** Each window that exceeds its budget emits a one-line `sniff-budget` log with the measured value, the limit, and the window length. No automatic enforcement occurs in this release.
- **No production baseline.** This policy is unvalidated against production traffic. Operators should measure with the `sniff-scheduler` counters and host RX/TX counters for at least 24 hours before setting limits.

This is explicitly a future extension; the current release provides only the observation surface. A strict host/container network cap needs deployment-level counters and enforcement.

## CLI

`torrentctl` defaults to `http://127.0.0.1:8080`. The address resolution order is:

1. `--address <origin>`
2. `TORRENT_CLIENT_ADDRESS`
3. `http://127.0.0.1:8080`

The token is optional for the default loopback listener and is resolved in the same way:

1. `--token <value>`
2. `TORRENT_CLIENT_TOKEN`

```console
# default — works against a stock instance with no configuration
uv run torrentctl status
uv run torrentctl list
uv run torrentctl add 'magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567'

# explicit remote endpoint
uv run torrentctl --address http://seedbox.example:8080 --token "$TOKEN" list
```

`all` means every currently valid handle in this process. It is accepted only for pause, resume, and reannounce. Quit remains a local interactive `q` command.

CLI exit codes are stable: `0` success, `2` command-line/configuration error, `3` API error, and `4` connection failure. Human output goes to stdout, JSON output is selected with `--json`, and errors go to stderr. Avoid passing a token directly on shared machines where process arguments are visible; prefer `TORRENT_CLIENT_TOKEN`.

## Security boundaries

Authorization is decided from the actual TCP peer address — the `client_address` of the accepted socket — not from request headers. Loopback peers (IPv4 `127.0.0.0/8`, IPv6 `::1`, and IPv4-mapped IPv6 loopback such as `::ffff:127.0.0.1`) are exempt from bearer authentication regardless of whether `MANAGEMENT_TOKEN` is configured. Non-loopback peers always need the correct bearer token; a missing or incorrect token is rejected with HTTP `401`.

Loopback listeners also enforce a same-origin / Host safeguard against cross-site browser requests and DNS-rebinding attacks: when a request carries an `Origin` header, the origin must exactly match the target — same scheme (always `http` for this plain-HTTP server), identical port, and the Origin host must match the validated request `Host` host under a defined normalization (lowercase, IPv6 brackets stripped). Different loopback IPs (for example `127.0.0.1` and `127.0.0.2`) are different origins and cannot cross-call. Origins with paths, userinfo, or invalid ports are rejected. The comparison uses the validated request `Host`, not the bind address, so valid same-origin requests work on wildcard listeners (`0.0.0.0` / `::`) when permitted. The `Host` header must also identify a loopback endpoint with a port that matches the bound port; mismatched or malformed Host values are rejected with HTTP `403`. Native CLI requests (which do not send `Origin`) continue to work unchanged as long as their `Host` header carries the correct bound port. Forwarding headers such as `X-Forwarded-For`, `Forwarded`, or `X-Real-IP` are deliberately not consulted — when a reverse proxy or tunnel delivers external requests as loopback connections, the proxy is responsible for policing its own access. This safeguard identifies the TCP peer; it does not identify the original client behind a proxy, and claims otherwise should be treated skeptically.

`docker-compose.yml` uses host networking by default, which means the loopback management listener is reachable from the host and from other containers that also use the host network namespace. It is not reachable from bridged containers. Do not re-publish the management port to the internet.


## HTTP API v1

Loopback requests do not require authentication. Non-loopback requests must include `Authorization: Bearer <token>` and are rejected with HTTP `401` when the token is missing or incorrect. All bodies are JSON.

| Method and path | Result |
| --- | --- |
| `GET /api/v1/status` | Instance identity, mode, live count, capacity |
| `GET /api/v1/torrents` | Snapshots of live libtorrent handles |
| `GET /api/v1/torrents/{info_hash}` | One live-handle snapshot |
| `POST /api/v1/torrents` | Asynchronously submit `{"source":"<magnet-or-v1-hash>"}` |
| `POST /api/v1/torrents/{info_hash-or-all}/pause` | Pause target(s) |
| `POST /api/v1/torrents/{info_hash-or-all}/resume` | Resume target(s) |
| `POST /api/v1/torrents/{info_hash-or-all}/reannounce` | Force tracker reannounce |

Example:

```console
curl -H "Authorization: Bearer $MANAGEMENT_TOKEN" \
  http://127.0.0.1:8080/api/v1/status

curl -X POST -H "Authorization: Bearer $MANAGEMENT_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"source":"0123456789abcdef0123456789abcdef01234567"}' \
  http://127.0.0.1:8080/api/v1/torrents
```

Successful status response:

```json
{
  "instance_id": "seedbox-east",
  "mode": "download",
  "live_torrent_count": 1,
  "capacity": 100
}
```

Each live torrent has these fields:

- `info_hash`: lowercase 40-character v1 or 64-character v2 info hash, the stable resource identifier
- `name`, numeric libtorrent `state`, `paused`, and `has_metadata`
- `progress`: fraction from `0.0` through `1.0`
- `total_size_bytes`, `total_download_bytes`, and `total_upload_bytes`
- `download_rate_bytes_per_second` and `upload_rate_bytes_per_second`
- `num_peers` and `num_seeds`

The live endpoints reflect the in-process handle registry only. They do not report SQLite metadata rows as active torrents. The metadata storage contract remains unchanged: `Torrent.total_size` is bytes and `TorrentFile.file_size` is whole MiB.

The live-handle inventory is independent of the expiring TTL cache used for discovery deduplication. A valid torrent stays visible and actionable after the deduplication entry expires; removal from the session removes it from the live inventory.

Adding returns HTTP `202` with `status: "accepted"`; libtorrent completes the asynchronous add later. V1 accepts a magnet containing a v1 `btih` or SHA-256 `btmh` identifier, or a 40-character v1 / 64-character v2 info hash. It never accepts a server-side `.torrent` path or file upload. Duplicate and capacity conflicts return HTTP `409`.

Errors have one shape:

```json
{"error":{"code":"not_found","message":"live torrent not found"}}
```

Common codes are `unauthorized` (401), `invalid_json` or `invalid_source` (400), `not_found` (404), `duplicate` or `capacity_reached` (409), `add_failed` (422), and `service_unavailable` (503). A queued command that times out before execution returns `command_cancelled` (503) and will not run later. If execution has already begun, the response is `outcome_unknown` (504); query the torrent state before retrying a mutation. Unknown internal failures return a generic `internal_error` without exposing file paths or exception details.

## Tests

```console
uv run python -m unittest discover -s tests -v
```
