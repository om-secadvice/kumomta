# mLua Integration with the Tokio Runtime

This document explains how KumoMTA embeds Lua and how Lua callbacks coexist with tokio's async runtime. It is for engineers who need to modify the policy engine, debug Lua-related performance issues, or add new Lua-callable Rust functions.

## The 30-second answer

KumoMTA uses **`mlua` with the `async` + `send` features** to run Lua 5.4 inside async tokio tasks. Each `Lua` instance is wrapped in a `LuaConfigInner` and pooled in a `VecDeque<LuaConfigInner>`. Every Lua callback invocation goes through this dance:

1. `load_config().await` — pop a VM off the pool, or create one if empty
2. `config.async_call_callback(&SIG, args).await` — call the registered Lua function and `.await` its async tasks
3. `config.put()` — return the VM to the pool

A VM is **not bound to a message**. The same VM may be checked out, used, returned, and re-used by a totally different message a microsecond later. There is no "per-message Lua state" — message-specific data flows through *function arguments*, not through globals.

---

## What mlua actually is

`mlua` is a Rust crate that embeds Lua. The fundamental type is **`Lua`** — one of these is **one entire Lua interpreter** with its own heap, its own `_G` (globals table), its own `package.loaded` (loaded modules), its own GC, and its own registry.

### Three mlua features that matter here

Look at `crates/config/Cargo.toml:12`:

```toml
mlua = {workspace=true, features=["vendored", "lua54", "async", "send", "serialize"]}
```

| Feature | What it does |
|---|---|
| `lua54` | Embeds Lua 5.4 (built from source via `vendored`) |
| `async` | Enables `lua.create_async_function(...)` (Lua functions backed by Rust `async fn`) and `func.call_async(...).await` (await a Lua call from Rust) |
| `send` | Forces all Lua handles (`Lua`, `Function`, `Table`) to be `Send`, so a `Lua` can move between tokio worker threads |
| `serialize` | Adds `lua.to_value(&serde_value)` and `lua.from_value::<T>(value)` |

The `async` feature is the magic. When Lua code calls a Rust async function (e.g., `kumo.dns.lookup_mx("gmail.com")`), mlua **suspends the Lua coroutine** at the C level, polls the Rust future, and resumes the coroutine when the future is ready. From Lua's perspective it looks blocking; from tokio's perspective it's a normal `.await`.

---

## Where the Lua VM lives in code

Two structs at `crates/config/src/lib.rs`:

```rust
// crates/config/src/lib.rs:71
struct LuaConfigInner {
    lua: Lua,            // the actual mlua interpreter
    created: Instant,    // for max-age expiry
    use_count: usize,    // for max-use expiry
    epoch: ConfigEpoch,  // for "is the policy file still current?"
}

pub struct LuaConfig {
    inner: Option<LuaConfigInner>,  // Option so we can take() on put()
}
```

The pool is a single global:

```rust
// crates/config/src/pool.rs:9
static POOL: LazyLock<Mutex<Pool>> = LazyLock::new(|| Mutex::new(Pool::new()));

struct Pool {
    pool: VecDeque<LuaConfigInner>,
}
```

---

## How many VMs are checked out per HTTP-injected message?

**Zero new VMs are created** in steady state. VMs are *checked out from the pool* multiple times per message.

A single HTTP inject of one recipient triggers **at minimum 4 separate VM checkouts** (each is a `load_config().await` + `config.put()` pair):

| # | Stage | File:line | Lua event |
|---|---|---|---|
| 1 | `inject_v1_impl` (per HTTP request) | `inject_v1.rs:990` | `HTTP_MESSAGE_GENERATED` ← 1 VM serves all recipients |
| 2 | `QueueManager::resolve` → `Queue::new` | `queue/queue.rs:112` | `GET_Q_CONFIG_SIG` ← skipped if queue exists |
| 3 | `Queue::insert_into_ready` (later) | `queue/queue.rs:1255` | `THROTTLE_INSERT_READY_SIG` |
| 4 | `ReadyQueueManager::compute_queue_name` | `ready_queue.rs:371` | `GET_EGRESS_PATH_CONFIG_SIG` |
| 5 | `SmtpDispatcher` per attempt | `smtp_dispatcher.rs:1232` | DKIM signing, etc. |
| 6 | `log_disposition` with hooks enabled | `logging/hooks.rs` | `should_enqueue_log_record` |

Per-recipient inside one request, the loop in `inject_v1_impl` reuses the same VM:

```rust
// crates/kumod/src/http_server/inject_v1.rs:990-1015
let mut config = load_config().await?;          // ← ONE checkout
for recip in &request.recipients {
    process_recipient(&mut config, ...).await   // ← reused per recipient
        // inside, calls config.async_call_callback(&HTTP_MESSAGE_GENERATED, ...)
}
config.put();                                    // ← return to pool
```

So a 1000-recipient request:

- **1 VM checkout** for the 1000-fold `HTTP_MESSAGE_GENERATED` calls
- **1 VM checkout** for `GET_Q_CONFIG_SIG` per *unique queue name* (cached after first call)
- The downstream queue/ready/dispatch checkouts happen later, asynchronously, on different tokio tasks

**When are new VMs actually constructed?** Only when `pool_get()` returns `None`:

```rust
// crates/config/src/lib.rs:116
pub async fn load_config() -> anyhow::Result<LuaConfig> {
    if let Some(pool) = pool_get() {
        return Ok(pool);          // ← hot path: reuse from pool
    }
    LUA_LOAD_COUNT.inc();          // ← only here when creating new
    let lua = Lua::new();          // brand-new mlua interpreter
    // ... re-runs the entire policy file from disk
    func.call_async::<()>(()).await?;
    LUA_COUNT.inc();
    ...
}
```

The Prometheus gauge `lua_count` tracks total alive VMs; `lua_load_count` tracks how often the cold path fires. Watch those in production.

---

## Control flow during a single inject

```
HTTP CLIENT                  RUST (axum + tokio)                      LUA VM (mlua)
───────────                  ───────────────────                      ─────────────
POST /api/inject/v1 ─────►   inject_v1() handler
                                   │
                                   │ inject_v1_impl()
                                   │
                                   │  load_config().await ──── pool_get() ─────► ┐
                                   │                                              │ if pool empty:
                                   │                                              │   Lua::new()
                                   │                                              │   register(funcs)
                                   │                                              │   load policy.lua
                                   │                                              │   call init chunk
                                   │  ◄────────── LuaConfig ──────────────────────┘
                                   │
                                   │  for recip in recipients:
                                   │      make_message(...)
                                   │      config.async_call_callback(
                                   │          &HTTP_MESSAGE_GENERATED, ...).await
                                   │           │
                                   │           │  set _KUMO_CURRENT_EVENT
                                   │           │  named_registry_value("kumomta-on-http_message_generated")
                                   │           │  func.call_async(args)  ──────► Lua coroutine resumes
                                   │           │                                   │
                                   │           │                                   │  user code:
                                   │           │                                   │    msg:set_meta(...)
                                   │           │                                   │    kumo.dns.lookup_mx(...)
                                   │           │                                   │     │ (Lua yields)
                                   │           │  ◄── future polled by tokio ──────┤
                                   │           │      (real DNS query happens)     │
                                   │           │  ──── future ready ──────────────►│
                                   │           │                                   │  (Lua resumes)
                                   │           │                                   │  return value
                                   │           ◄─── result ────────────────────────┘
                                   │
                                   │  QueueManager::insert_or_unwind(...)
                                   │      └─► Queue::new() if first time:
                                   │            load_config().await  (NEW pool checkout)
                                   │            ...same dance for GET_Q_CONFIG_SIG
                                   │            config.put()
                                   │
                                   │  config.put()  ──── pool_put() ────────────────► VecDeque
                                   │
                                   ◄── 200 OK
```

The two key boundaries:

**Rust → Lua** (`func.call_async(args).await`): mlua uses Lua's coroutine API. From Rust's perspective it's a future. From Lua's perspective, the body of your `kumo.on('http_message_generated', function(msg) ... end)` is just running normally.

**Lua → Rust async** (`kumo.dns.lookup_mx(...)`): When the Lua code calls a function created via `lua.create_async_function(|lua, args| async { ... })`, mlua:

1. Pauses the Lua coroutine at the C boundary
2. Returns the Rust future to the outer `call_async`
3. tokio polls the future
4. When the future resolves, mlua resumes the Lua coroutine with the return value

A long-running Lua callback does not block a tokio worker, as long as the Lua code awaits on Rust async functions for its I/O.

---

## What is global in a VM?

Each fresh VM has these globals, set up by `load_config()` at `crates/config/src/lib.rs:116-181`:

```
                ┌──────────────────────────── Lua VM ────────────────────────────┐
                │                                                                │
                │  GLOBALS TABLE (_G):                                           │
                │  ├── kumo               ← module table from get_or_create_module│
                │  │   ├── on             ← function (from kumo-server-common)  │
                │  │   ├── start_esmtp_listener   ← async function              │
                │  │   ├── dns.lookup_mx          ← async function              │
                │  │   ├── make_queue_config      ← function                    │
                │  │   └── ...all functions registered by RegisterFunc...       │
                │  ├── package.path       ← prefixed with /opt/kumomta/etc/...  │
                │  ├── package.loaded     ← Lua modules loaded by `require`     │
                │  ├── _KUMO_CURRENT_EVENT  ← name of the currently-firing event│
                │  ├── _VALIDATING_CONFIG ← only if running with --validate     │
                │  └── (anything the policy file's init.lua set at top level)   │
                │                                                                │
                │  REGISTRY (lua.named_registry_value):                          │
                │  ├── "kumomta-on-pre_init"        ← registered handler(s)     │
                │  ├── "kumomta-on-http_message_generated" ← registered handler │
                │  ├── "kumomta-on-get_queue_config" ← Table of handlers if Multiple
                │  ├── "kumomta-event-registrars-<name>" ← debug stack info     │
                │  └── ...one entry per event the policy registered for         │
                │                                                                │
                │  HEAP (Lua GC):                                                │
                │  ├── any tables/closures the policy created                   │
                │  ├── lruttl cache contents (if policy uses kumo.memoize etc.) │
                │  └── upvalues captured in handler closures                    │
                └────────────────────────────────────────────────────────────────┘
```

Registered handlers are stored under keys like `"kumomta-on-<event_name>"` — generated by `decorate_callback_name()` at `crates/config/src/lib.rs:836`:

```rust
pub fn decorate_callback_name(name: &str) -> String {
    format!("kumomta-on-{name}")
}
```

When `config.call_callback(&SIG, args).await` runs, it does `lua.named_registry_value::<Function>("kumomta-on-http_message_generated")` to find the registered handler — a hash lookup in the Lua registry.

If the event signature is `Multiple`, the registry value is a **Table** of functions instead of a single function (`crates/config/src/lib.rs:792-806`):

```rust
match lua.named_registry_value::<mlua::Value>(&decorated_name)? {
    Value::Table(tbl) => {
        for func in tbl.sequence_values::<mlua::Function>().collect::<Vec<_>>() {
            let func = func?;
            let result: mlua::MultiValue = func.call_async(args.clone()).await?;
            if result.is_empty() { continue; }   // try next handler
            ...
        }
    }
    Value::Function(func) => { ... }            // single-handler path
}
```

`Multiple` handlers run sequentially until one returns a non-empty value.

---

## Are VMs stateless during processing of message hooks?

**No, but the statelessness is achieved by convention, not enforcement.**

There is **no "current message" or "current request" implicit state in the VM**. All message-specific data is passed as function arguments. So if you write:

```lua
kumo.on('http_message_generated', function(msg, auth_info)
  msg:set_meta('tenant', 'acme')
end)
```

The `msg` is a `mlua::UserData` wrapping a `Message`. It has no global home — it's an argument, lives on the Lua stack, and goes away when the function returns.

**However**, the VM definitely accumulates state across calls:

- `_KUMO_CURRENT_EVENT` is set fresh each time (`set_current_event` at `lib.rs:188`), so it's not stale, but it *is* mutable global state visible to all your Lua code.
- Anything `init.lua` set at top level (configs, lookup tables, lru caches) **persists for the life of the VM**. This is intentional — it's how policy avoids re-loading shaping rules on every request.
- If your handler does `_G.last_msg = msg`, that data leaks between messages and even between *different events* on the same VM. Don't do that.

The pool's `set_gc_on_put(percentage)` knob (`crates/config/src/pool.rs:37`) lets you stochastically run `lua.gc_collect()` when returning a VM, to bound this state growth — but it's 0% by default for performance.

---

## How does pooling work?

Three knobs, all atomic, configurable from Lua:

```rust
// crates/config/src/pool.rs:17-22
static MAX_AGE:   AtomicUsize = AtomicUsize::new(300);    // seconds
static MAX_USE:   AtomicUsize = AtomicUsize::new(1024);   // calls per VM
static MAX_SPARE: AtomicUsize = AtomicUsize::new(8192);   // pool capacity
static GC_ON_PUT: AtomicUsize = AtomicUsize::new(0);      // 0-100% GC chance
```

### Checkout (`pool_get`)

```rust
// crates/config/src/pool.rs:71
pub fn get(&mut self) -> Option<LuaConfigInner> {
    let max_age = Duration::from_secs(MAX_AGE.load(Ordering::Relaxed) as u64);
    loop {
        let mut item = self.pool.pop_front()?;            // FIFO
        LUA_SPARE_COUNT.dec();
        if item.created.elapsed() > max_age
           || item.epoch != get_current_epoch() {
            continue;                                      // drop stale, try next
        }
        item.use_count += 1;
        return Some(item);
    }
}
```

**FIFO** ordering (`pop_front` / `push_back`) means VMs cycle through usage instead of one VM getting hammered while others sit cold — better for distributing the `max_use` budget.

Stale VMs (over max-age or wrong epoch) are silently dropped here, not at put-time. So the pool may take a few ticks to drain after a config reload.

### Return (`pool_put`)

```rust
// crates/config/src/pool.rs:84
pub fn put(&mut self, config: LuaConfigInner) {
    let epoch = get_current_epoch();
    if config.epoch != epoch { return; }                      // stale? drop
    if self.pool.len() + 1 > MAX_SPARE.load(...) { return; }  // pool full? drop
    if config.created.elapsed() > max_age
       || config.use_count + 1 > MAX_USE.load(...) {
        return;                                                // worn out? drop
    }
    let prob = GC_ON_PUT.load(...);
    if prob != 0 {
        let chance = (rand::random::<f32>() * 100.) as usize;
        if chance <= prob {
            config.lua.gc_collect()?;                          // optional GC
        }
    }
    self.pool.push_back(config);
    LUA_SPARE_COUNT.inc();
}
```

Three reasons a VM gets dropped instead of returned:

1. **Epoch mismatch** — policy file changed since this VM was created
2. **Age exceeded** — VM is older than `MAX_AGE` (300s default)
3. **Use count exceeded** — VM has handled `MAX_USE` (1024 default) calls

Drop is what frees a VM — `Drop for LuaConfigInner` (`lib.rs:79`) decrements `LUA_COUNT`. The actual Lua heap teardown happens when `Lua` itself drops.

### The "config idler" thread

There's a **dedicated OS thread** spawned by `Pool::new()` at `pool.rs:48-54`:

```rust
std::thread::Builder::new()
    .name("config idler".to_string())
    .spawn(|| loop {
        std::thread::sleep(Duration::from_secs(30));
        POOL.lock().expire();
    })
```

Every 30 seconds it sweeps the pool and drops any VM whose `created.elapsed() >= MAX_AGE` or whose epoch is stale. This is the only background activity — there's no eager refilling.

### Decision flow

```
                    ┌─────────────────────┐
                    │   load_config()     │
                    └──────────┬──────────┘
                               │
                       pool_get()?
                          │       │
              Some VM ◄───┘       └───► None
                  │                       │
        ┌─────────┴────────┐              ▼
        │ epoch ok?        │       Lua::new()
        │ age ok?          │       run policy
        │                  │       LUA_LOAD_COUNT++
        └─────────┬────────┘       (cold path: slow)
                  │
                  ▼
            (use the VM)
                  │
                  ▼
            config.put()
                  │
        ┌─────────┴────────┐
        │ epoch ok?        │── stale ──► drop ──► Drop for LuaConfigInner ──► LUA_COUNT--
        │ pool not full?   │── full   ──► drop
        │ age ok?          │── old    ──► drop
        │ use_count <max?  │── worn   ──► drop
        └─────────┬────────┘
                  │ all checks pass
                  ▼
            push_back to pool
            LUA_SPARE_COUNT++
```

---

## Lazy or eager pool fill?

**100% lazy.**

There is no warm-up loop, no `for i in 0..N { create_vm() }`. `Pool::new()` only spawns the idler thread; it does not pre-create VMs.

The only VM ever created at startup is the **one** built by `set_policy_path`:

```rust
// crates/config/src/lib.rs:90
pub async fn set_policy_path(path: PathBuf) -> anyhow::Result<()> {
    POLICY_FILE.lock().replace(path);
    let config = load_config().await?;   // ← cold path: build first VM, run policy
    config.put();                         // ← put it straight into the pool
    Ok(())
}
```

This is called once during `StartConfig::run` (`crates/kumo-server-common/src/start.rs:53`) before any listeners come up. It exists only to **fail-fast on policy syntax errors at startup** — not to warm the pool.

After that, every other VM is born on demand at `lib.rs:122` (`Lua::new()`) when `pool_get()` returns `None`. The first SMTP/HTTP burst after startup will pay this cost; pool growth tracks demand.

**Performance implication:** the cold path runs `tokio::fs::read_to_string` on the policy file *every time*, then `func.call_async` to execute the entire init script. For complex policies with `require()` chains and shaping data loads, this can be tens of milliseconds. Pool sizing matters under bursty load — `MAX_SPARE` should comfortably exceed your steady-state concurrent Lua callers.

---

## Can the same VM process hooks for different messages?

**Yes — that's the whole point.** VMs are message-agnostic. The pool has no knowledge of messages.

A single VM during its life (≤ 300s, ≤ 1024 uses) could be checked out and returned by:

- An HTTP injection processing 50 recipients
- An SMTP server `smtp_server_message_received` for an inbound from gmail.com
- 17 separate `get_queue_config` resolutions
- A `should_enqueue_log_record` for a delivery from yesterday's queue
- A `tsa_init` callback (in tsa-daemon, which has its own pool)

The only thing that "binds" Lua state to a particular call is:

1. The arguments passed to `func.call_async(args)`
2. `_KUMO_CURRENT_EVENT` is overwritten by `set_current_event()` at the start of every call (`lib.rs:188`)

This is also why the `await-holding-invalid-types` clippy rule (in `.clippy.toml`) and the `LuaConfig::put()` discipline matter — multiple tokio tasks share the pool, and holding a VM during a long `.await` reduces effective pool capacity for everyone else.

---

## Other things worth knowing

### `RegistryKey` — the escape hatch for "this VM remembers an object"

`async_call_ctor` at `lib.rs:317` is special. It runs a constructor like `kumo.on('make_smtp_session', function() return { state = ... } end)` and stores the returned Lua value in the registry, returning a `RegistryKey`:

```rust
let value: Value = func.call_async(args.clone()).await?;
Ok(inner.lua.create_registry_value(value)?)
```

That key is **only valid on this specific VM**. The dispatcher then uses `with_registry_value(&key, |val| ...)` to access that object on subsequent dispatches. This is how `LuaQueueDispatcher` (`lua_deliver.rs`) holds onto a per-connection Lua object that survives across messages — but it must call the same VM each time. The `LuaConfig` is **kept** (not put back) for the entire lifetime of that dispatcher's connection.

In the Lua-protocol delivery path, **one VM is bound to one outbound connection**. This is the exception to "VMs are stateless across messages."

### `convert_args_and_call_callback` and `kumo.spawn_task`

The function at `lib.rs:212` is for `kumo.spawn_task` — a Lua-callable that lets policy fire its own custom event. Inside `spawn_task` (`crates/kumo-server-common/src/lib.rs:474`), KumoMTA spawns a **brand new OS thread** with a dedicated single-thread tokio runtime, then calls `load_config().await` *on that runtime* to get a VM:

```rust
std::thread::Builder::new().name(format!("spawned-task-{}", params.event_name))
    .spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()...build().unwrap();
        runtime.block_on(async move { params.run().await });
    })?;
```

`kumo.spawn_task` is fire-and-forget background work. It does **not** share the VM of the caller; it grabs its own from the pool.

### Why `config.put()` is manual instead of `Drop`-based

The big comment at `lib.rs:236-256` explains this. If a future containing a Lua call gets cancelled mid-flight, the Lua VM may be in a weird state with half-completed coroutines holding async locks/semaphores. Returning that VM to the pool would propagate the corruption. By making `put()` explicit, callers signal "I completed successfully, this VM is clean to reuse." On cancel, the VM just gets dropped via the `Option<LuaConfigInner>` field.

This means **every code path that uses `LuaConfig` must call `.put()` on the success path only** — search for the `config.put();` calls and you'll see they always come *after* a successful operation, never inside an error branch.

### Epoch invalidation

The `epoch.rs` module spawns a tokio task every 10 seconds (started by `start_monitor` at `epoch.rs:172`) that:

1. Globs `/opt/kumomta/etc/**/*.{lua,json,toml,yaml}`
2. SHA-256 hashes their contents
3. If the hash changed, calls `bump_current_epoch()` which increments `EPOCH` and broadcasts via watch channel

After that, all pooled VMs whose `epoch` field doesn't match get dropped on next get-or-put. Within a few seconds of editing a policy file, the entire pool turns over.

---

## TL;DR diagram

```
                    POOL (VecDeque<LuaConfigInner>)
                    ╔════════════════════════════════╗
                    ║  [VM]  [VM]  [VM]  ...         ║   max_spare=8192
                    ╚════════════════════════════════╝
                       ▲                         │
                       │ pool_put()              │ pool_get()
                       │ (drop if stale)         │ (drop & retry if stale)
                       │                         ▼
                ┌──────┴────────────────────────────────┐
                │       LuaConfig (in-flight)           │
                │   inner: Lua + epoch + use_count      │
                └──────┬────────────────────────────────┘
                       │
                       │  config.async_call_callback(&SIG, args)
                       ▼
                ╔═══════════════════════════════════════════╗
                ║  Lua VM                                    ║
                ║                                            ║
                ║  named_registry_value("kumomta-on-X")     ║
                ║    └► Function or Table<Function>          ║
                ║         └► .call_async(args).await         ║
                ║              ├─► Lua coroutine runs        ║
                ║              ├─► may call kumo.* (Rust)    ║
                ║              │   └─► returns future        ║
                ║              │       └─► tokio polls       ║
                ║              │           └─► ready, resume ║
                ║              └─► returns mlua::MultiValue  ║
                ╚═══════════════════════════════════════════╝
                       │
                       ▼
                  back to caller as Rust value via FromLuaMulti
```

Three numbers to remember:

- **300s** — max VM age
- **1024** — max calls per VM
- **8192** — max spare VMs

And one principle: **the VM is the unit of lifetime, the message is the unit of arguments. Don't conflate them.**
