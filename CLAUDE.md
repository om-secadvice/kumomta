# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

KumoMTA is a high-performance open-source MTA (Message Transfer Agent) written in Rust. It is designed for outbound email at scale. Policy and behavior are configured via Lua scripts at runtime.

## Build & Development Commands

```bash
# Build all primary binaries
make build
# or individually:
cargo build -p kumod
cargo build -p tsa-daemon
cargo build -p kcli

# Run the server locally (trace logging)
KUMOD_LOG=kumod=trace cargo run -p kumod -- --policy simple_policy.lua

# Full test suite (builds + lua tests + nextest integration tests)
make test

# Run only Lua policy tests
make test-lua   # cargo run -p run-lua-tests

# Run only nextest integration tests (no openapi update)
make int-test

# Run tests for a single crate
cargo nextest run --no-fail-fast -p kumod

# Run a specific test by name
cargo nextest run --no-fail-fast --no-capture -p integration-tests -- <test_name>

# Lint
make clippy

# Format (requires nightly toolchain + stylua + black)
make fmt

# Type check without building
make check   # cargo check
```

**Toolchain**: Rust 1.92 (stable), pinned in `rust-toolchain.toml`. Nightly is only needed for `make fmt`. `tokio_unstable` is always enabled via `.cargo/config.toml`.

**Test runner**: `cargo-nextest`. Slow tests are terminated after 2 minutes (configured in `.config/nextest.toml`).

## Architecture

The project is a Cargo workspace under `crates/`. The key binaries are:

### `crates/kumod` — Main MTA Daemon
The core process. Accepts inbound SMTP, manages queued messages, and delivers outbound SMTP.

- **`smtp_server.rs`** — SMTP listener (inbound)
- **`smtp_dispatcher.rs`** — SMTP delivery engine (outbound)
- **`queue/`** — Scheduled queue management: `manager.rs` owns all queues, `queue.rs` is a single per-domain queue, `maintainer.rs` drives retry/expiry logic
- **`ready_queue.rs`** — Messages ready for immediate delivery; throttles and dispatches connections
- **`spool.rs`** — Persists messages to disk/RocksDB via the `spool` crate
- **`http_server/`** — axum-based HTTP API for injection (`inject_v1.rs`) and admin operations (bounce, suspend, rebind, trace, inspect)
- **`logging/`** — Delivery event logging (disposition records)
- **`mod_kumo.rs`** — Exposes Lua API bindings (the `kumo.*` namespace in policy scripts)

### `crates/tsa-daemon` — Traffic Shaping Automation Daemon
Separate daemon that monitors delivery responses and automatically adjusts sending rates/limits. Reads shaping rules from a Lua policy file and maintains state in a local database.

### `crates/kcli` — CLI Tool
Command-line tool that talks to a running `kumod` over HTTP. Provides subcommands for bounce, suspend, rebind, queue summary, message inspection, and SMTP tracing.

### `crates/config` — Lua Policy Engine
Central to all behavior. Wraps `mlua` to load and execute Lua policy scripts. Key abstractions:
- `declare_event!` macro defines named Lua callbacks (`"http_message_generated"`, `"pre_init"`, etc.)
- `LuaConfig` manages pooled Lua VM instances (pool is bounded; reuses VMs across requests)
- Policy files are re-loaded on config epoch changes

### Supporting Crates
- **`kumo-template`** — Template engine supporting Jinja (minijinja), Handlebars, and Static dialects; used by the injection API
- **`mailparsing`** — MIME email parser and builder
- **`rfc5321`** — SMTP protocol parser (`nom`-based) and client
- **`spool`** — Pluggable message persistence (RocksDB-backed)
- **`throttle`** — Rate limiting primitives
- **`bounce-classify`** — Classifies SMTP bounce responses
- **`kumo-spf`**, **`kumo-dmarc`**, **`dkim`** — Email authentication
- **`mta-sts`** — MTA-STS policy fetching
- **`kumo-api-types`** — Shared request/response types for the HTTP API (used by both `kumod` and `kcli`)
- **`integration-tests`** — Spawns real `kumod` and `tsa-daemon` processes against test fixtures; uses `cargo-nextest`

## Code Conventions

- **HTTP API handlers** use `utoipa` for OpenAPI schema generation. New endpoints must be added to the `router_with_docs!` macro in `http_server/mod.rs`.
- **Metrics** are declared with `declare_metric!` (from `kumo-prometheus`) and use the `metrics` crate facade.
- **Lua events** are declared with `declare_event!` (from the `config` crate).
- Lua policy callbacks use the pattern: declare a static event signature → call it from async Rust via `LuaConfig`.
- `dashmap` references must not be held across `.await` points — enforced by the clippy config in `.clippy.toml`.

## Formatting Tools
- Rust: `cargo +nightly fmt`
- Lua: `stylua --config-path stylua.toml .`
- Python (docs scripts): `black`

## Docs
Documentation lives in `docs/` and is built with MkDocs:
```bash
./docs/build.sh          # build
./docs/build.sh serve    # live-reload server
```
OpenAPI spec is updated by `./docs/update-openapi.sh` (run automatically by `make test`). Update `docs/generate-toc.py` when adding or removing doc pages.
