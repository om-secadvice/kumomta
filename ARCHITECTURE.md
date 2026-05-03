# Architecture

This document is for engineers onboarding to KumoMTA. It explains the *why* behind the layout — what each piece does, how messages flow through the system, and which files to read when you need to change a particular behavior.

For day-to-day commands (build, test, format), see [CLAUDE.md](CLAUDE.md). For user-facing configuration, see [docs/](docs/) or <https://docs.kumomta.com>.

---

## What KumoMTA Is

KumoMTA is a high-performance outbound MTA: it accepts mail (over SMTP or HTTP), persists it durably, decides where and when to deliver it, manages outbound SMTP connections (with throttling, retries, TLS, MX selection), and writes structured delivery logs. It is the open-source equivalent of commercial MTAs like PowerMTA, Momentum, and Halon.

**Two key design choices shape the codebase:**

1. **Lua is the configuration language.** Almost every behavior — what queue a message goes into, what egress source to use, what to do when a delivery fails, what an SMTP server should reply with — is delegated to a Lua callback. The Rust code provides the runtime, the I/O, and the data structures; Lua provides the policy. This means the `config` crate and the `kumo.*` Lua module are central to understanding *anything* in the system.

2. **Multiple specialized tokio runtimes, not one global pool.** Different subsystems (ready queues, queue maintainers, logging, HTTP injection, Lua execution) get their own thread pools, sized as fractions of `available_parallelism()`. This isolates noisy neighbors: a Lua hook that blocks does not stall the SMTP server.

---

## Process Layout (Three Binaries)

```
┌──────────┐     ┌──────────────┐     ┌──────────┐
│  kumod   │◄───▶│  tsa-daemon  │     │   kcli   │
│  (MTA)   │HTTP │  (shaping)   │     │  (admin) │
└──────────┘     └──────────────┘     └──────────┘
     ▲                  ▲                   │
     │                  └─── reads delivery │
     │                       logs           │
     └──────────────HTTP─────────────────────┘
```

| Binary | Crate | Role |
|---|---|---|
| `kumod` | `crates/kumod` | The MTA. Runs SMTP/HTTP listeners, owns queues, performs delivery. |
| `tsa-daemon` | `crates/tsa-daemon` | Traffic Shaping Automation. Watches kumod's delivery logs and tells kumod to suspend/bounce/throttle when delivery patterns trip configured rules. |
| `kcli` | `crates/kcli` | CLI client. Talks to a running kumod over its HTTP admin API. Subcommands: `bounce`, `suspend`, `rebind`, `inspect-message`, `queue-summary`, `trace-smtp-client`, `trace-smtp-server`, `top`, `provider-summary`, `xfer`. |

The shared HTTP API contract lives in **`crates/kumo-api-types`** and is consumed by both kumod (server) and kcli (client).

---

## Message Lifecycle (The Big Picture)

This is the single most important diagram in the codebase. Almost every file in `crates/kumod/src/` plays a role in one of these stages.

```
                        ┌─────────────────────────────────────┐
                        │  RECEPTION                          │
                        │                                     │
  SMTP client ─────────▶│  smtp_server.rs                     │
                        │   ├─ EHLO/MAIL/RCPT/DATA            │
  HTTP client ─────────▶│   └─ Lua: smtp_server_message_received
   (POST /api/inject/v1)│                                     │
                        │  http_server/inject_v1.rs           │
                        │   └─ template render + Lua hook     │
                        └────────────────┬────────────────────┘
                                         │ Message created
                                         ▼
                        ┌─────────────────────────────────────┐
                        │  PERSISTENCE  (crates/spool)        │
                        │                                     │
                        │  meta + data written to disk        │
                        │  (LocalDisk or RocksDB backend)     │
                        └────────────────┬────────────────────┘
                                         │ SpoolId assigned
                                         ▼
                        ┌─────────────────────────────────────┐
                        │  SCHEDULED QUEUE                    │
                        │                                     │
                        │  queue/manager.rs   (DashMap)       │
                        │     └▶ queue/queue.rs (one per dom) │
                        │            └▶ time-wheel (timeq)    │
                        │                                     │
                        │  Lua: get_queue_config              │
                        └────────────────┬────────────────────┘
                                         │ when due time arrives
                                         ▼
                        ┌─────────────────────────────────────┐
                        │  READY QUEUE                        │
                        │                                     │
                        │  ready_queue.rs                     │
                        │     ├─ throttle (rate limits)       │
                        │     ├─ source selection (egress)    │
                        │     └─ FIFO of messages awaiting    │
                        │        an idle connection           │
                        │                                     │
                        │  Lua: get_egress_path_config        │
                        └────────────────┬────────────────────┘
                                         │
                                         ▼
                        ┌─────────────────────────────────────┐
                        │  DISPATCH                           │
                        │                                     │
                        │  smtp_dispatcher.rs (SMTP delivery) │
                        │  lua_deliver.rs     (Lua dispatch)  │
                        │  xfer/              (peer-to-peer)  │
                        │  Maildir / Null sinks               │
                        └────────────────┬────────────────────┘
                                         │
                  ┌──────────────────────┼──────────────────────┐
                  ▼                      ▼                      ▼
             Permanent fail        Transient fail         Delivered
                  │                      │                      │
                  │              requeue (with backoff)         │
                  │                      │                      │
                  ▼                      ▼                      ▼
                        ┌─────────────────────────────────────┐
                        │  LOGGING                            │
                        │                                     │
                        │  logging/disposition.rs             │
                        │     ├─ files.rs   (segmented JSONL) │
                        │     └─ hooks.rs   (Lua webhook)     │
                        │                                     │
                        │  Lua: should_enqueue_log_record     │
                        └─────────────────────────────────────┘
```

Read this diagram alongside the file map in [Where to Read What](#where-to-read-what) below.

---

## The Lua Policy Model (`crates/config`)

Every meaningful decision in kumod runs through Lua. The `config` crate is what makes that ergonomic.

### How an Event Is Plumbed
Three steps wire up a Lua callback:

1. **Declare the event signature** in Rust with `declare_event!`:
   ```rust
   declare_event! {
       pub static GET_Q_CONFIG_SIG: Multiple(
           "get_queue_config",
           domain: &str, tenant: Option<&str>, campaign: Option<&str>, ...
       ) -> QueueConfig;
   }
   ```
   `Single` means at most one Lua handler may register; `Multiple` allows several handlers, all invoked in order.

2. **Call it from async Rust** via `LuaConfig::async_call_callback`:
   ```rust
   let cfg: QueueConfig = config.async_call_callback(&GET_Q_CONFIG_SIG, (...)).await?;
   ```

3. **Register a handler in Lua** in the policy file:
   ```lua
   kumo.on('get_queue_config', function(domain, tenant, campaign, ...)
       return kumo.make_queue_config { ... }
   end)
   ```

### Lua VM Pooling
- Lua VMs (`mlua`) are **not cheap to create** and are not `Send + Sync`-friendly across awaits. The `config` crate keeps a pool of pre-loaded VMs (`pool.rs`).
- `load_config().await` checks one out; `LuaConfig::put()` returns it. The pool is bounded; under load you may block waiting for a VM.
- VMs carry an "epoch" (`config/epoch.rs`). When the policy file changes (or `kumo.reload_config()` is called), the epoch bumps and stale VMs are discarded on return.
- `await`ing while holding a Lua VM is allowed (the runtime is async-aware), but holding one across long-lived awaits hurts throughput.

### The `kumo.*` Lua Namespace
`crates/kumod/src/mod_kumo.rs` registers the Lua module. Every Rust function exposed to Lua (`kumo.make_queue_config`, `kumo.start_esmtp_listener`, `kumo.dns.lookup_mx`, etc.) lives behind this surface. When you add a new configuration knob, you almost always add a function here and a corresponding `declare_event!` callback that the policy can register against.

### Key Events to Know
| Event | Purpose | Declared in |
|---|---|---|
| `pre_init` / `init` | One-shot startup hooks (define spool, listeners, sources) | `main.rs` |
| `validate_config` | Run by `--validate` to dry-check policy | `main.rs` |
| `smtp_server_ehlo` / `_mail_from` / `_rcpt_to` / `_message_received` / `_data` | SMTP reception decisions | `smtp_server.rs` |
| `get_listener_domain` | Per-domain listener config | `smtp_server.rs` |
| `get_queue_config` | What does this scheduled queue look like? | `queue/queue.rs` |
| `get_egress_path_config` | What does this destination path look like? | `ready_queue.rs` |
| `requeue_message` | Last-chance interception before requeue | `queue/manager.rs` |
| `throttle_insert_ready_queue` | Hook around scheduled→ready transition | `queue/queue.rs` |
| `should_enqueue_log_record` | Filter delivery logs | `logging/hooks.rs` |
| `http_message_generated` | Post-injection hook | `http_server/inject_v1.rs` |

---

## Reception

### SMTP Inbound — `crates/kumod/src/smtp_server.rs` (~3600 lines)
The SMTP listener is started by `kumo.start_esmtp_listener {}` in Lua. It is a hand-rolled SMTP/ESMTP state machine driven by the parser in `crates/rfc5321` (a `nom`-based RFC 5321 implementation that also includes a fuzz target — see `make fuzz` notes in DEVELOPERS.md).

Key concepts:
- **`ConnectionMetaData`** is the per-connection bag of state (peer IP, identity, EHLO domain, TLS info, XCLIENT, custom Lua-set fields). It is passed into every Lua callback so policy can branch on connection context.
- Each protocol verb fires a Lua event; failed validation surfaces as `RejectError` and produces a structured rejection log via `logging/rejection.rs`.
- TLS configs are cached in an `lruttl` cache because building a `rustls::ServerConfig` is expensive.
- `DeferredSmtpInjectionDispatcher` lets policy defer the decision about where to put a message until *after* the SMTP transaction completes (via the synthetic `deferred_smtp_inject.kumomta.internal` queue).
- `SmtpServerTraceManager` powers the live trace endpoint that `kcli trace-smtp-server` connects to.

### HTTP Inbound — `crates/kumod/src/http_server/inject_v1.rs`
The injection API accepts JSON, optionally renders body/headers via `kumo-template` (Jinja, Handlebars, or Static dialects), produces one `Message` per recipient, and then takes the same path as SMTP-received messages.

Other handlers in `http_server/` are **administrative**, not for traffic:
- `admin_bounce_v1` — bounce messages matching criteria
- `admin_suspend_v1` / `admin_suspend_ready_q_v1` — pause queues
- `admin_rebind_v1` — change a queue's metadata (e.g., move to a different tenant) at runtime
- `admin_inspect_message` / `admin_inspect_scheduled_queue` — debugging
- `admin_trace_smtp_client_v1` / `admin_trace_smtp_server_v1` — websocket-based protocol traces
- `check_liveness_v1` — readiness probe

Adding a new endpoint means: implement the handler with `utoipa` annotations, register it in the `router_with_docs!` macro in `http_server/mod.rs`, and rerun `./docs/update-openapi.sh` (which `make test` does for you).

---

## Persistence — `crates/spool` and `crates/message`

### The `Message` Object — `crates/message/src/message.rs`
A `Message` is a reference-counted wrapper around metadata + body. Both halves can be **offloaded** to disk and lazily reloaded; the `MessageFlags` bitfield tracks dirty state. Three Prometheus gauges (`message_count`, `message_meta_resident_count`, `message_data_resident_count`) make this visible.

This eviction is what allows kumod to hold millions of queued messages in memory: most of them have only a small in-memory descriptor, with their body sitting on disk until a delivery attempt loads it back.

### The `Spool` Trait — `crates/spool/src/lib.rs`
```rust
trait Spool {
    async fn load(&self, id: SpoolId) -> Result<Vec<u8>>;
    async fn store(&self, id: SpoolId, data: ..., force_sync: bool, deadline: ...) -> Result<()>;
    async fn remove(&self, id: SpoolId) -> Result<()>;
    fn enumerate(&self, sender, start_time) -> Result<()>;
    async fn cleanup(&self) -> Result<()>;
    async fn shutdown(&self) -> Result<()>;
    async fn advise_low_memory(&self) -> Result<isize>;
}
```

There are **two registered spools** (a `meta` spool and a `data` spool — set via `spool::set_meta_spool` / `set_data_spool`) and **two implementations**:
- `local_disk.rs` — files in a sharded directory tree, one file per message
- `rocks.rs` — RocksDB (preferred at scale; faster crash recovery, better small-write throughput)

`SpoolId` is a v1 UUID encoded as a hex path (`crates/spool/src/spool_id.rs`); the timestamp embedded in the UUID is what lets `enumerate(start_time=...)` skip ahead during startup recovery.

### Startup Recovery
On startup, kumod calls `enumerate` and replays every entry into the queue manager. The recovery code is in `crates/kumod/src/spool.rs`. Note the warning in the source: do NOT use `QueueManager::insert_or_unwind` during enumeration — a config error there would *delete the spool*.

---

## Queues (the Hot Path)

There are **two queue layers**, and the difference matters.

### Scheduled Queue — `queue/`
Holds messages by their **due time**. One queue per `(campaign:tenant@domain!routing_domain)` tuple. Parsing of these names lives in `crates/message/src/queue_name.rs` (`QueueNameComponents::parse`).

- **`queue/manager.rs`**: `QueueManager::MANAGER` is a process-wide `DashMap<String, QueueSlot>` keyed by queue name. Negative caching (`QueueSlot::Failed`) avoids hammering Lua when `get_queue_config` keeps returning errors. `Resolving` is a semaphore-based stampede guard so concurrent inserts coalesce.
- **`queue/queue.rs`**: A single scheduled queue (`Queue`). Holds the `QueueConfig`, the bounce/suspend overlays, and the underlying time-ordered structure.
- **`queue/strategy.rs`**: Choose between `TimerWheel`, `SkipList`, `SingletonTimerWheel`, or `SingletonTimerWheelV2`. The singleton variants (default) share **one** time-wheel across all queues, dramatically reducing per-queue overhead at large queue counts.
- **`queue/maintainer.rs`**: Background tasks that pop ready entries from the time-wheel, age out empty queues, refresh `QueueConfig`, and apply admin bounces/suspends.
- **`queue/insert_context.rs`**: An audit-trail enum (`InsertReason::Received`, `Requeue`, `Recovery`, ...) that follows a message through the queue layer for diagnostic logs.

The underlying timer is **`crates/timeq`** — a hashed hierarchical timer wheel with O(1) insert/pop. `pop()` returns either `Items(...)` or a `Sleep(Duration)` hint telling the caller how long until the next entry is due.

### Ready Queue — `ready_queue.rs` (~2400 lines)
Holds messages whose due time has passed and that are **ready to be sent** as soon as a connection becomes available. One ready queue per egress *path* (source IP × destination site).

Key abstractions:
- **`Dispatcher`** drives one outbound connection. Loops: pull message from queue → call protocol-specific `QueueDispatcher` → log disposition → repeat.
- **`QueueDispatcher`** trait has implementations:
  - `SmtpDispatcher` (`smtp_dispatcher.rs`) — outbound SMTP via `crates/rfc5321`
  - `LuaQueueDispatcher` (`lua_deliver.rs`) — Lua-implemented protocol (used for HTTP webhooks, AMQP, Kafka, custom destinations)
  - `XferDispatcher` (`xfer/`) — kumod-to-kumod message transfer
  - Maildir, Null, etc.
- **`FifoReservation`** — a two-step "make room for a message in the ready queue" pattern that prevents over-commit when many tasks are racing to enqueue.
- **Egress source selection** (`egress_source.rs`) — chooses one IP/hostname from a weighted `EgressPool`. Supports HAProxy and SOCKS5 proxying. The `kumo-wrap` and `proxy-server` crates are the haproxy/SOCKS5 server side of this.

Failure handling:
- Permanent (5xx) → `log_disposition(RecordType::Bounce)` + remove from spool.
- Transient (4xx, network) → requeue into the scheduled queue with exponential backoff (`retry_interval` × 2^attempt, capped at `max_retry_interval`), or expire if `max_age` exceeded.
- Connection-level errors can mark a whole site as "broken TLS" via the `BROKEN_TLS_BY_SITE` `lruttl` cache, downgrading future attempts.

### Throttling — `crates/throttle`
Generic Cell Rate Algorithm (GCRA) implementation. Throttles can be local-only (in-process atomics) or backed by Redis (with the `redis-cell` module) for cluster-wide limits. Used for connection rates, message rates, recipient rates, etc. The Redis Lua script is in `throttle/src/limit.lua`.

---

## Logging — `crates/kumod/src/logging/`

Every delivery decision is logged. Two sinks, configured in policy:
- **`files.rs`** — segmented compressed JSONL files on disk (`zstd`). Rotated by size/time. Read by `crates/tailer` and consumed by tsa-daemon.
- **`hooks.rs`** — synthesized as messages and routed through a special internal queue, so a Lua webhook delivery uses the same machinery as real mail (durable, retried, throttled).

Records are typed (`RecordType::Reception`, `Delivery`, `TransientFailure`, `Bounce`, `Expiration`, `AdminBounce`, `OOB`, `Feedback`, ...). The Lua callback `should_enqueue_log_record` lets policy filter or reroute records before they hit a sink. Classification rules (`logging/classify.rs`) tag bounce reasons via the `crates/bounce-classify` crate, which has a sizable rule database covering common ESP responses.

---

## Traffic Shaping Automation — `crates/tsa-daemon`

A separate process. It does not handle mail; it handles *policy*.

1. **Reads kumod's delivery logs** (the JSONL files, tailed live).
2. **Matches each event against rules** (`shaping_config.rs`) — e.g., "if `gmail.com` returns a 4.7.0 deferral 5 times in 1 minute from this source, suspend that ready queue for 10 minutes."
3. **Maintains state** in a SQLite database (`database.rs` + `state.rs`). State survives restarts.
4. **Publishes results** (`publish.rs`) — when kumod calls `get_egress_path_config`, the policy library `policy-extras/shaping` fetches the current shaping document from tsa-daemon over HTTP and merges in any active suspensions/throttles.

Rules and their hashes (`RuleHash` = SHA-256) are how tsa-daemon avoids double-applying the same rule to the same site. The `mod_auto.rs` module exposes the Lua API used by `tsa-daemon`'s init script.

---

## Lifecycle and Runtime

### `crates/kumo-server-runtime`
Defines the `Runtime` abstraction — a named tokio runtime (its own thread pool) sized as a fraction of CPU count. Each subsystem creates one:

| Runtime | Pool size | Used by |
|---|---|---|
| `localset` (default) | `cpus / 4` | catch-all spawns |
| `qmaint` | `cpus / 4` | scheduled queue maintainers |
| `readyq` | `cpus / 2` | ready queue and dispatchers |
| `readyq_maint` | `cpus / 4` | ready queue maintainers |
| `httpinject` | `cpus * 3 / 8` | HTTP injection request handling |
| `logging` | `cpus / 4` | log file writers |
| `spoolin` | configurable | spool enumeration on startup |

Each runtime exports its size and parked-thread counts as Prometheus metrics (`thread_pool_size`, `thread_pool_parked`). Custom pools can be defined in Lua and referenced by ready queues via `readyq_pool_name` — the dispatcher will spawn into the named pool instead of the shared one. On Linux, `dump_all_runtimes()` produces tokio-console-style task traces, exposed at the `/metrics.json` admin endpoint family.

### `crates/kumo-server-lifecycle`
Provides:
- **`Activity`** — a refcounted token. Anything doing work that must finish before shutdown obtains one. `LifeCycle::wait_for_shutdown()` only completes when all `Activity`s have been dropped. Drop-on-shutdown order matters: listeners drop their Activity first (refusing new work), then in-flight connections finish.
- **`ShutdownSubcription`** — a watch channel; long-running loops `select!` on `shutting_down().await` to break out.
- Signal handling (SIGTERM/SIGINT) and the `is_shutting_down()` flag.

### `crates/kumo-server-common`
Cross-cutting infrastructure used by both `kumod` and `tsa-daemon`:
- `start.rs` — common startup boilerplate (logging init, panic hooks, memory limit, register Lua funcs, run init future, wait for shutdown).
- `http_server/` — axum scaffolding (`router_with_docs!`, `AppError`, `AppState`), basic auth, IP allow-listing.
- `acct.rs` — accounting (auth audit, spool accounting DB).
- `disk_space.rs` — `MonitoredPath` watches free space/inodes and refuses spool writes below thresholds.
- `nodeid.rs` — stable node UUID persisted on disk.

---

## Other Notable Crates

| Crate | Role |
|---|---|
| `kumo-template` | Renders Jinja (`minijinja`) / Handlebars / Static templates. Used by HTTP injection and any Lua code that wants templating. |
| `mailparsing` | Lenient MIME parser/builder. Conformance disposition lets policy decide what to do with malformed mail. |
| `rfc5321` | SMTP protocol — parser (`nom`), client (`SmtpClient`), and types (`Response`, `EnhancedStatusCode`, `EnvelopeAddress`). |
| `dkim` | DKIM signing/verification. Uses a dedicated thread pool for crypto. |
| `kumo-spf`, `kumo-dmarc` | SPF and DMARC evaluation. |
| `mta-sts`, `dns-resolver`, `mod-dns-resolver` | Email DNS plumbing — MTA-STS policy fetch, DANE-aware MX resolution (forked openssl branch in workspace `[patch]`). |
| `lruttl` | LRU + TTL cache. The `declare_cache!` macro auto-registers caches as Prometheus metrics. |
| `kumo-prometheus` | The metrics facade. `declare_metric!` is the standard way to add a new metric. |
| `kumo-server-memory` | Memory tracking, jemalloc tuning, pressure signals (`subscribe_to_memory_status_changes_async`). Used by spools and queues to drop caches under pressure. |
| `mod-redis`, `mod-amqp`, `mod-kafka`, `mod-nats`, `mod-sqlite`, `mod-http` | Lua-callable backends for queues, throttles, and webhooks. Each `mod-*` crate exposes a Lua module via `register`. |
| `kumo-api-types` | The HTTP wire types (shaping, xfer, egress path, tsa). Bumping a struct here requires checking both server and client code. |
| `kumo-api-client` | Reusable HTTP client used by `kcli`, `tsa-daemon`, and integration tests to talk to a kumod. |
| `integration-tests` | Spawns real `kumod`/`tsa-daemon` subprocesses against tempdir-backed spools. The harness in `src/kumod.rs` is what most tests build on. |
| `run-lua-tests` | Discovers and runs `.lua` test files (mostly under `assets/policy-extras/`). |
| `crates/proxy-server`, `crates/kumo-wrap` | The HAProxy / SOCKS5 outbound proxy implementation that pairs with `EgressSource::ha_proxy_server` / `socks5_proxy_server`. |

---

## Cross-Cutting Conventions

These are enforced by tooling or by long-standing patterns. Knowing them up front saves review cycles.

- **No `dashmap` references across `.await`.** Enforced by `.clippy.toml` (`await-holding-invalid-types`). Holding a `DashMap` ref across an await can deadlock with another writer on the same shard. If you need to await, clone the value out and drop the ref first.
- **`tokio_unstable` is always on** (`.cargo/config.toml`). Code may freely use `tokio::runtime::Handle::dump`, task IDs, etc.
- **Format with nightly rustfmt**, not stable (`make fmt`). The `imports_granularity = "Module"` rule will reorder imports, so re-format before committing.
- **Slow tests are killed at 60s** (`.config/nextest.toml`). If a test legitimately needs more, set `slow-timeout` in its `[test]` section.
- **OpenSSL is patched in `[patch.crates-io]`** to a KumoCorp fork that adds DANE support. Don't blindly bump the openssl version.
- **Use `declare_metric!` and `declare_cache!`** rather than registering ad-hoc — they auto-wire into the `/metrics` endpoint and into the metric-metadata dump.
- **Use `rt_spawn` / `Runtime::spawn`** with a label rather than bare `tokio::spawn`. The label appears in runtime dumps and metrics.
- **Lifetimes around Lua VMs**: do not hold a `LuaConfig` across an unbounded await. Get one, use it, `put()` it back.

---

## Where to Read What

A pragmatic index by intent:

| If you want to change... | Start here |
|---|---|
| What an SMTP server replies to EHLO/MAIL/RCPT/DATA | `crates/kumod/src/smtp_server.rs` + the `smtp_server_*` Lua events |
| The HTTP injection API | `crates/kumod/src/http_server/inject_v1.rs` + `crates/kumo-template` |
| How messages are stored on disk | `crates/spool/` (trait + impls) and `crates/kumod/src/spool.rs` (orchestration) |
| Retry timing / queue selection | `crates/kumod/src/queue/queue.rs` + `queue/config.rs` |
| Outbound SMTP behavior (TLS, MX, batching) | `crates/kumod/src/smtp_dispatcher.rs` + `crates/rfc5321` |
| Adding a new admin API endpoint | `crates/kumod/src/http_server/`, then `kumo-api-types`, then `kcli` |
| Adding a new Lua-callable function | `crates/kumod/src/mod_kumo.rs` (or one of the `mod-*` crates) |
| The metrics surface | `crates/kumo-prometheus/` + grep `declare_metric!` |
| Lua policy examples | `simple_policy.lua`, `sink.lua`, `examples/`, `assets/policy-extras/` |
| Traffic shaping rules | `crates/tsa-daemon/src/shaping_config.rs` + `kumo-api-types::shaping` |
| Bounce classification rules | `crates/bounce-classify/` |
| MIME parsing edge cases | `crates/mailparsing/` |
| DNS / MX resolution behavior | `crates/dns-resolver/`, `crates/mod-dns-resolver/` |
| Integration test setup | `crates/integration-tests/src/kumod.rs` |

---

## Onboarding Suggestions

If you are reading this for the first time, a useful path:

1. Run `KUMOD_LOG=kumod=trace cargo run -p kumod -- --policy simple_policy.lua` and send a test message via netcat to port 2025. Watch the trace logs.
2. Read `simple_policy.lua` end-to-end. Every `kumo.on(...)` corresponds to a Lua event somewhere in the Rust source — grep for the event name.
3. Read `crates/kumod/src/main.rs` to see the startup sequence.
4. Pick one stage of the lifecycle diagram above and follow a single message through it in the source.
5. Run `make int-test` and pick one failing/passing test from `crates/integration-tests/src/test/` — these are the most readable examples of the system end-to-end.
6. Skim the `docs/userguide/` for operator-facing concepts (egress pools, shaping, accounting). Many class names in the Rust source map 1:1 to docs sections.
