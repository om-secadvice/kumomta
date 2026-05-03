# HTTP Inject API — Internals & Performance

This document explains the internals of the `POST /api/inject/v1` endpoint: how messages are generated, how template substitutions are wired, where time is spent, and the performance characteristics of high-substitution payloads. It ends with a concrete proposed design for **per-recipient JSON metadata that gets stringified into an SMTP header**.

This is for engineers modifying the inject path or trying to understand why a particular payload is slow.

> **Companion reading**: `lua-integration.md` (in this directory) — explains the Lua VM/pool side of the picture, which the inject API touches via the `http_message_generated` event.

---

## TL;DR

1. The HTTP injection request is **one templating job per recipient**, *not* one per request. Templates are compiled once and rendered N times.
2. Templates compile to a `CompiledTemplates` self-referential struct held in a `Compiled` value that lives only for the duration of the request.
3. Each recipient render builds a **fresh `serde_json::Map`** by merging globals + per-recipient substitutions + builtins (`email`, `name`, `to_header`).
4. The hot path is **synchronous CPU work** — `expand_for_recip` does no I/O. Async work is bookended around it: load Lua VM, save spool, fire `http_message_generated`, enqueue.
5. Recipient-specific `substitutions` are a `HashMap<String, serde_json::Value>` and override globals on key collision.
6. **There is no current API for "attach this JSON blob as a header"** — you can encode it yourself in the `headers` map, but you have to JSON-stringify it client-side and pay full per-recipient template re-rendering. The proposal at the end of this doc adds a first-class API for this.

---

## Request → Response high-level flow

```
                          axum routes POST /api/inject/v1
                                         │
                                         ▼
                          inject_v1()                             inject_v1.rs:1231
                          │
                          │ activity_for_peer()  ◄── 503 if shutting down / OOM / disk full / spool not ready
                          │
                          │ LIMIT.throttle_quantity(...)  ◄── kumo.set_httpinject_recipient_rate_limit
                          │
                          ▼
                          HTTPINJECT.spawn(...)        ◄── 3/8 * cpus thread pool (named "httpinject")
                                         │
                                         ▼
                          inject_v1_impl()                           inject_v1.rs:968
                          │
                          │ request.normalize()  ◄── moves from/subject/reply_to into headers map
                          │
                          │ request.compile()  ◄── PARSES TEMPLATES ONCE  (pure CPU; no async)
                          │     creates Compiled { env_and_templates, attached }
                          │
                          │ if request.deferred_generation:
                          │     queue the request itself; return 200 immediately
                          │
                          │ load_config().await  ◄── ONE Lua VM checkout per request
                          │
                          │ for recip in request.recipients {
                          │     process_recipient(&mut config, ...).await
                          │       ├─ make_message(...)
                          │       │   ├─ expand_for_recip(...)        ◄── RENDERS TEMPLATES
                          │       │   ├─ optionally prepend Received: header
                          │       │   ├─ Message::new_dirty(...)
                          │       │   └─ message.set_meta("reception_protocol", "HTTP") etc.
                          │       │
                          │       ├─ config.async_call_callback(&HTTP_MESSAGE_GENERATED, ...)
                          │       │
                          │       └─ if queue != "null":
                          │            ├─ trace_headers.apply_supplemental(&message)
                          │            ├─ if !deferred_spool: message.save(None).await
                          │            ├─ log_disposition(Reception)
                          │            └─ QueueManager::insert_or_unwind(...)
                          │ }
                          │
                          │ config.put()  ◄── return Lua VM to pool
                          │
                          ▼
                          200 OK { success_count, fail_count, failed_recipients, errors }
```

The shape to internalize: **the inject loop is a *for each recipient* loop**, sharing one set of compiled templates and one Lua VM, but doing a full render + Lua callback + queue insert per recipient.

---

## The four request shapes

The request body is `InjectV1Request` (`inject_v1.rs:136`). The `content` field is a tagged union (`enum Content`):

```rust
pub enum Content {
    Rfc822(String),                          // ← a complete RFC822 string; one big template
    Builder { text_body, html_body, amp_html_body, attachments, headers, from, subject, reply_to },
}
```

This produces four practical request shapes:

| Shape | `content` | What gets templated | Output |
|---|---|---|---|
| **Raw RFC822** | `Content::Rfc822(string)` | The whole raw message string | `MimePart::parse(rendered).rebuild()` to normalize |
| **Builder, text only** | `Content::Builder { text_body: Some(_), .. }` | text_body + every header value | `text/plain` |
| **Builder, multipart** | `Content::Builder { text_body, html_body, attachments, .. }` | text_body, html_body, amp_html_body, every header value | `multipart/alternative` (+ `multipart/related` if inline attachments) |
| **Deferred generation** | any of the above with `deferred_generation: true` | nothing yet | The request itself is serialized to a Message and queued to `generator.kumomta.internal`; expansion happens later in `HttpInjectionGeneratorDispatcher` (`inject_v1.rs:1280`) |

Attachments are **never** templated (`inject_v1.rs:171` docstring confirms: *"Attachments are not subject to template substitution"*). They are decoded once in `attachment_data()` (base64 if `base64: true`, else raw UTF-8 bytes) and cloned into every recipient's MIME tree.

---

## How template compilation works

The two-phase compile/render pattern in `compile()` (`inject_v1.rs:627`) exists because the underlying minijinja crate hands back **borrowed references** to templates owned by the `Environment`. To hold both in one struct, KumoMTA uses the `self_cell` crate.

### Phase 1: parse and add to environment

```rust
// crates/kumod/src/http_server/inject_v1.rs:627
let mut env = TemplateEngine::with_dialect(self.template_dialect.into());

env.add_template("text_body.txt", text_body_string)?;
env.add_template("html_body.html", html_body_string)?;     // ".html" enables auto-escaping
env.add_template("amp_html_body.html", amp_body_string)?;
for (header_name, value) in headers.iter() {
    env.add_template(format!("headers[{header_name}]"), value)?;
}
```

Note the file-extension trick: minijinja treats `.html` templates as auto-escaped (HTML entities). `text_body.txt` and the synthetic `headers[X-Foo]` names are *not* auto-escaped. This matters for security and correctness.

`TemplateEngine::with_dialect` (`kumo-template/src/lib.rs:103`) builds one of three engines:

```
TemplateDialect::Jinja  ──►  minijinja::Environment + minijinja_contrib + a custom
                              "normalize_smtp_response" filter
TemplateDialect::Static ──►  HashMap<String, String> — no parsing, no rendering
TemplateDialect::Handlebars ──►  handlebars::Handlebars registry with recursive_lookup=true
```

### Phase 2: collect references and freeze

```rust
// crates/kumod/src/http_server/inject_v1.rs:710
let env_and_templates = CompiledTemplates::try_new(env, |env: &TemplateEngine| {
    get_templates(env, &self.content)   // returns Vec<Template<'env, 'env>>
})?;
```

`CompiledTemplates` is a `self_cell` (defined at `kumo-template/src/lib.rs:278`) that owns the `TemplateEngine` and a `TemplateList<'env>` of references back into it:

```rust
self_cell!(
    pub struct CompiledTemplates {
        owner: TemplateEngine,
        #[covariant]
        dependent: TemplateList,         // Vec<Template<'env, 'source>>
    }
);
```

This is one allocation that holds both. After this point the `Compiled` struct is just a `(self-referential templates, Vec<MimePart>)` pair sitting on the stack of `inject_v1_impl`. **It is built once per request** and never mutated; rendering reads it concurrently-safely (no `&mut`).

### Why this matters

The order of templates in the `Vec<Template>` is the order `expand_for_recip` will index them by:

```
[0] = text_body (if present)
[1] = html_body (if present)
[2] = amp_html_body (if present)
[3..] = each header in BTreeMap insertion order
```

`expand_for_recip` walks an `id` counter (`inject_v1.rs:514`) through the same order. **Adding a new templated field requires updating both `compile()` and `expand_for_recip()` in lockstep** or the indices desync silently.

---

## Substitution data model — globals vs per-recipient

There are **three sources** of substitution variables, in priority order from low to high:

```
                                       ┌──────────────────────────┐
                                       │  request.substitutions   │  ← global; one per request
                                       │  HashMap<String, Value>  │
                                       └────────────┬─────────────┘
                                                    │
                                       ┌────────────▼─────────────┐
                                       │  builtins (always set)   │
                                       │  email, name, to_header  │  ← overrides globals
                                       └────────────┬─────────────┘
                                                    │
                                       ┌────────────▼─────────────┐
                                       │ recipient.substitutions  │  ← overrides everything
                                       │  HashMap<String, Value>  │
                                       └────────────┬─────────────┘
                                                    │
                                                    ▼
                                          serde_json::Map
                                          serialized as the template ctx
```

The actual code at `inject_v1.rs:484-512`:

```rust
pub fn expand_for_recip(
    &self,
    recip: &Recipient,
    global_subst: &HashMap<String, Value>,
    content: &Content,
) -> anyhow::Result<String> {
    let mut subst = serde_json::Map::new();
    for (k, v) in global_subst {
        subst.insert(k.clone(), v.clone());      // 1. globals
    }
    subst.insert("email".to_string(), recip.email.to_string().into());
    if let Some(name) = &recip.name {
        subst.insert("name".to_string(), name.to_string().into());
    }

    let to_mailbox = Address::Mailbox(Mailbox { ... });
    subst.insert("to_header".to_string(), to_mailbox.encode_value().to_string().into());  // 2. builtins

    for (k, v) in &recip.substitutions {
        subst.insert(k.clone(), v.clone());      // 3. per-recipient (wins on conflict)
    }
    let subst = serde_json::Value::Object(subst);
    ...
}
```

Three things to notice:

1. **Values can be any JSON type**, not just strings. You can pass `"age": 42` and use `{{ age }}` or `{% if age >= 18 %}`. This is documented at the `Recipient.substitutions` schema (`inject_v1.rs:131`).

2. **Per-recipient overrides globals.** This means if you set `request.substitutions.tier = "free"` and `request.recipients[0].substitutions.tier = "premium"`, recipient 0 sees "premium". If you wanted "global wins," you'd need to omit the key from per-recipient.

3. **Builtins (`email`, `name`, `to_header`) are sandwiched between globals and recipient.** A global named `email` is overwritten by the builtin. A recipient-defined `email` *substitution* would overwrite the builtin — but in practice recipients have their email in the top-level `email` field, so this is rarely surprising.

---

## What `expand_for_recip` actually does, render by render

For each recipient, here's the work for a typical Builder request with `text_body`, `html_body`, and 3 headers:

```
expand_for_recip(recip, global_subst, content)
├── build subst Map        ◄── O(globals + recip.substitutions) hashmap inserts
│                              all values are CLONED from the request
│
├── id = 0
│
├── text/plain part:
│   builder.text_plain(self.env_and_templates.borrow_dependent()[0].render(&subst)?)
│   id += 1
│   ◄── minijinja walks compiled bytecode, does serde-driven variable lookup
│
├── text/html part:
│   builder.text_html(self.env_and_templates.borrow_dependent()[1].render(&subst)?)
│   id += 1
│
├── for each header (BTreeMap order):
│   self.env_and_templates.borrow_dependent()[id].render(&subst)?
│   id += 1
│   builder.push(Header::new_unstructured(name, expanded))
│
├── if no `To:` header was defined: builder.set_to(to_mailbox)
│
├── for part in self.attached: builder.attach_part(part.clone())
│   ◄── MimePart cloning is shallow (Cow-based); body bytes are not duplicated
│
└── builder.build()?.to_message_bytes() → String
```

So for a request with N recipients and T templates (text + html + amp + headers), there are:

- **N recipient iterations**
- **N × T template renders**
- **N × (globals + per-recipient + 3 builtins) substitution-map inserts**
- **N × attachment_count `MimePart::clone()` calls** (cheap; Cow)
- **N message builds** (`MessageBuilder::build` → `to_message_bytes` is allocations + UTF-8 validation)

There are also `N` `make_message` `set_meta` calls writing `reception_protocol`, `received_from`, etc. — each takes the metadata mutex.

**There is exactly one Lua VM checkout for the whole request**, and *N* invocations of `http_message_generated` against it (`inject_v1.rs:844`). See `lua-integration.md` for the VM-level details.

---

## Attachments — handled once, attached N times

```rust
// crates/kumod/src/http_server/inject_v1.rs:720
fn attachment_data(&'_ self) -> anyhow::Result<Vec<MimePart<'_>>> { ... }
```

Called once during `compile()`. For each attachment:

- If `base64: true`, decode once into `decoded_data: Vec<u8>`
- Wrap as a `MimePart::new_binary(content_type, bytes, AttachmentOptions { ... })`
- Push to `attached: Vec<MimePart<'_>>`

Then in `expand_for_recip`:
```rust
for part in &self.attached {
    builder.attach_part(part.clone());
}
```

`MimePart::clone()` from `mailparsing` is a shallow clone — the body bytes are wrapped in `Cow<'a, [u8]>` so they're not copied. This means a 5MB attachment is decoded once, held in `Compiled`, and "cloned" cheaply N times. Memory cost is O(attachment_size + N × pointer-sized overhead), not O(N × attachment_size).

This is one of the few clearly-good performance traits of the API. **Use the Builder + attachments form rather than embedding base64 attachments in `Content::Rfc822`**, which would re-template and re-parse them per recipient.

---

## Where the Lua hook fits in

The single per-recipient Lua callback fires from `process_recipient` at `inject_v1.rs:844`:

```rust
// per-recipient, after make_message but before queue insert
config.async_call_callback(
    &HTTP_MESSAGE_GENERATED,
    (message.clone(), SerdeWrappedValue(auth.clone())),
).await?;
```

The Lua signature (`inject_v1.rs:38`) is:

```rust
config::declare_event! {
static HTTP_MESSAGE_GENERATED: Single(
    "http_message_generated",
    message: Message,
    auth_info: SerdeWrappedValue<AuthInfo>,
) -> ();
}
```

`Single` means only one handler. The handler can mutate the message (set queue meta, prepend headers, replace body), and the result drives `message.get_queue_name()` immediately after (`inject_v1.rs:852`). So this is where you'd hook things like:

```lua
kumo.on('http_message_generated', function(msg, auth_info)
  msg:set_meta('tenant', 'acme')
  msg:set_meta('campaign', auth_info.identity)
  msg:prepend_header('X-Custom', 'something')
end)
```

A few notes:

- The callback runs on the `httpinject` thread pool (`HTTPINJECT` runtime, `inject_v1.rs:51`), sized at `cpus * 3 / 8` by default.
- Lua side accesses to `msg.set_meta`, `msg.get_meta`, `msg.prepend_header` are async; they can yield and let other recipients in the same request progress on different worker threads.
- The same VM is reused across all N recipients in this request (one `load_config` at the top of `inject_v1_impl`, one `put` at the bottom).

---

## Performance — high-substitution-count payloads

Now the part you actually asked about. Where does time go when you have a payload like 50 recipients × 200 substitution keys each?

### Cost model (per recipient)

| Work | Cost | Scales with |
|---|---|---|
| Build substitution map | O(G + R + 3) clones of `serde_json::Value` | G = globals, R = recipient subs |
| Each template render | O(template_size + variable_lookups) | minijinja walks bytecode |
| `serde_json::Value::clone()` on string values | One alloc + memcpy of the string | Per cloned string |
| `serde_json::Value::clone()` on objects/arrays | Recursive clone (allocs everywhere) | Tree depth × node count |
| Attachment clone | shallow (Cow) | Free |
| Message build + `to_message_bytes` | O(message_size) UTF-8 validation + serialization | Output size |
| `Message::new_dirty` | one alloc + Mutex init | Constant |
| Spool save (if `!deferred_spool`) | I/O on data + meta spools | Output size |
| Lua callback `http_message_generated` | depends on user code | User-defined |
| QueueManager::insert_or_unwind | DashMap lookup + maybe `get_queue_config` Lua call (cached) | Constant amortized |

### The five hotspots

#### 1. Substitution-map clones

```rust
let mut subst = serde_json::Map::new();
for (k, v) in global_subst {
    subst.insert(k.clone(), v.clone());     // ◄── EVERY recipient pays this
}
```

For N recipients with G global substitutions, this is **N × G value-clones**. If your globals are large (e.g., a 10KB JSON tree under one key), you allocate that 10KB per recipient. The JSON `Value::Object`/`Value::Array` clone is recursive.

If you have a 5KB image-URLs dictionary in globals and 1000 recipients, that's 5MB of redundant per-recipient allocation. The render itself only reads — none of it needs to be cloned.

**Ways to mitigate today**:
- Move large invariant data out of `request.substitutions` and into a Lua-side lookup or a side database accessed via a custom Jinja filter.
- Use `Content::Rfc822` with a tighter template that minimizes variable lookups.

**Possible future optimization**: switch the merging to a layered context (read globals from one map, recipient from another, builtins from a third) without cloning. minijinja has the machinery for this (`minijinja::context!` macro composes contexts). But it would require keeping `&'a` references to the request alive through `expand_for_recip`, which already holds `request` by reference, so this is feasible. Today the code does the simple `clone-and-merge`.

#### 2. Per-recipient template render — what minijinja actually does

Minijinja templates are parsed to bytecode at `add_template` time (Phase 1). At `render` time, minijinja:

1. Serializes the `&serde_json::Value` context into its internal `JinjaValue` (one walk over the tree)
2. Executes the bytecode, reading the context for every `{{ var }}` and `{% expr %}`
3. Captures output into a `String` (via `render_captured_to`)

For a 10KB body with 50 substitution sites, expect on the order of low-hundreds of microseconds per render on modern hardware. So 1000 recipients × 3 templates ≈ a few hundred milliseconds of pure render CPU. This is usually dwarfed by Lua callbacks and spool I/O — but if the body is large and you have many recipients, it matters.

**Concrete pitfall**: each header value is also a template (compiled once, rendered N times). If you have 30 headers and 99% of them are static, you still pay parse + render for every one. **For static headers, prefer a `template_dialect` of `"Static"` if your body is also static, or split static headers into a Lua hook that sets them via `msg:prepend_header`.**

#### 3. `MessageBuilder::build` and UTF-8 validation

```rust
String::from_utf8(builder.build()?.to_message_bytes())?
```

`to_message_bytes` writes headers + body + boundary markers + attachments into a `Vec<u8>`. Then `String::from_utf8` validates. For a multipart message with HTML body and an inline image, this is a few KB of work plus the attachment bytes. Hot path; little to optimize without rewriting the builder API.

For `Content::Rfc822`, there's an additional `MimePart::parse(...).rebuild()` step (`inject_v1.rs:518`) that re-parses what we just rendered to ensure it's valid MIME and to regenerate the headers. This is **expensive** for large RFC822 payloads. If you have a fully-formed RFC822 string and just want to substitute placeholders, the Builder form is slightly cheaper because it skips the parse-rebuild round-trip.

#### 4. Spool save

`message.save(None).await` writes both meta and data spools. For 1000 recipients with a 50KB body each, you write 50MB. The spool runs on its own thread pool, but the inject loop awaits each save before moving on — there's no batching.

`request.deferred_spool: true` skips this write at injection time (the spool happens only on first transient failure). This is a major throughput knob for large payloads, but documented as risky (`inject_v1.rs:187`): if the process crashes before the message is delivered, the message is lost.

#### 5. Lua hook cost

`http_message_generated` is called once per recipient. If your handler does anything non-trivial (DB lookup, complex routing logic), that cost is N×. The Lua VM is shared across recipients, so VM checkout is amortized — but the **work inside the handler is per-recipient**.

### `deferred_generation: true` — the throughput escape hatch

Documented at `inject_v1.rs:208-263` and implemented at `inject_v1.rs:892` (`queue_deferred`). When set:

1. The injection request body is serialized to JSON
2. Wrapped in a `Message` with that JSON as the data (sender = whatever you supplied, recipient = `<>`)
3. Set `meta.queue = "generator.kumomta.internal"` and inserted into the synthetic generator queue
4. Returned to the caller immediately with `success_count: 0`

Later, the queue's dispatcher (`HttpInjectionGeneratorDispatcher` at `inject_v1.rs:1280`) drains messages, deserializes back to `InjectV1Request`, and calls `inject_v1_impl(...)` against the `httpinject` runtime — running the same expansion pipeline asynchronously.

This **decouples ingress from expansion**, eliminating back-pressure latency. Consequence: a request that would take 30s to process synchronously can be acknowledged in milliseconds. The downside is that errors during expansion are not surfaced to the original caller; they go to the kumod logs.

You can pair it with `set_httpinject_recipient_rate_limit` (the global throttle at `inject_v1.rs:55`) and a custom `get_egress_path_config` for `routing_domain == "generator.kumomta.internal"` (the snippet at `inject_v1.rs:241`) to control how fast expansion runs.

### Summary of perf knobs

| Knob | Effect | Risk |
|---|---|---|
| `template_dialect: "Static"` | Skip template parsing entirely; treat content as literal | Loses substitution; only useful if templating wasn't needed |
| `deferred_spool: true` | Skip per-message spool write at injection | Message loss on crash |
| `deferred_generation: true` | Async expansion; instant 200 response | No surfaced error per recipient; needs queue tuning |
| `set_httpinject_threads(N)` | Resize the `httpinject` runtime | Steals CPU from other pools |
| `set_httpinject_recipient_rate_limit("N/s")` | Global recipient rate cap | Adds queueing latency at ingress |
| Move static work into Lua | Compile lookups once at startup | Increases policy code complexity |
| Use Builder, not Rfc822, for templated content | Avoid parse-rebuild round-trip per recipient | Builder is less expressive |

---

## Proposed design — recipient-specific JSON metadata as an SMTP header

> **Status**: design proposal. Not implemented. Presented here so reviewers can evaluate before writing code.

### The problem

Today, if a sender wants to attach recipient-specific structured data (e.g., a tracking object) to each generated message:

- They can put it in `recipient.substitutions` and reference it from a `headers` map entry like `"X-Tracking": "{{ tracking | tojson }}"`. **This works**, but: (a) requires the user to remember the `tojson` filter, (b) the JSON is rendered through the template engine like any other value (slow if the JSON is large), and (c) every recipient pays template parse cost for this header even though the header *content* is just a JSON-stringified blob.
- They can stick the data in `meta` via the `http_message_generated` Lua hook, then have the Lua hook also call `msg:prepend_header()` with the JSON-stringified value. **This works**, but: forces every user to write Lua glue, and the data is sent over the wire in the inject request *as part of the request body* (not per-recipient), or has to be looked up from somewhere else.
- The existing `trace_headers.include_meta_names` mechanism (`smtp_server.rs:343`) base64-encodes a small JSON object derived from message metadata into a header. It is **not per-recipient by design** — its inputs are the per-message metadata that exists *after* `http_message_generated` has run, plus the recipient list. It also wraps everything in a marker (`"_@_": "\\_/"`) to mark it as a KumoMTA trace header for FBL parsing.

What's missing is a **first-class way to ship a JSON object per-recipient through the inject API and have it land verbatim in a custom SMTP header.**

### Proposed API

Extend `Recipient` with an optional `header_metadata` field:

```rust
// crates/kumod/src/http_server/inject_v1.rs:103
pub struct Recipient {
    pub email: String,
    pub name: Option<String>,
    pub substitutions: HashMap<String, Value>,

    /// Optional map of HTTP-injection-time headers whose values are
    /// arbitrary JSON. Each key becomes a header name on the generated
    /// message; each value is JSON-stringified (compact form, no
    /// indentation) and inserted as the header value.
    ///
    /// These headers are added AFTER template expansion and AFTER the
    /// http_message_generated Lua callback, so they cannot be mutated
    /// by the policy and they cannot interfere with template indices.
    ///
    /// Header names must match the [a-zA-Z0-9-]+ pattern. Values are
    /// strictly serialized as compact JSON; no template expansion is
    /// performed on either.
    #[serde(default)]
    pub header_metadata: BTreeMap<String, Value>,
}
```

Example payload:

```json
{
  "envelope_sender": "noreply@example.com",
  "content": { "text_body": "Hello {{ name }}", "subject": "Hi" },
  "recipients": [
    {
      "email": "alice@example.com",
      "name": "Alice",
      "header_metadata": {
        "X-Customer-Profile": {
          "tier": "gold",
          "signup_year": 2021,
          "preferences": { "newsletter": true, "promotions": false }
        },
        "X-Order-Context": { "last_order_id": "ORD-12345", "ltv": 4287.50 }
      }
    },
    {
      "email": "bob@example.com",
      "header_metadata": {
        "X-Customer-Profile": { "tier": "free", "signup_year": 2024 }
      }
    }
  ]
}
```

Each recipient's resulting message gets headers like:

```
X-Customer-Profile: {"tier":"gold","signup_year":2021,"preferences":{"newsletter":true,"promotions":false}}
X-Order-Context: {"last_order_id":"ORD-12345","ltv":4287.5}
```

### Where it slots into the pipeline

The header injection happens after template expansion and after the `http_message_generated` Lua callback, but before queue insertion. This placement has two important properties:

1. **Templates are not rendered for these values**: avoid the per-recipient template parse cost for what is structurally just a JSON dump.
2. **Lua cannot mutate them**: simple, predictable, secure-by-default for tracking IDs and audit metadata.

```
process_recipient()
├── make_message()
│   ├── expand_for_recip()    ◄── templates rendered here (subject, body, headers map)
│   └── Message::new_dirty()
│
├── config.async_call_callback(&HTTP_MESSAGE_GENERATED, ...)
│
├── apply_header_metadata(&recip, &message)    ◄── NEW STEP: inject per-recipient JSON headers
│
├── trace_headers.apply_supplemental(&message)  ◄── existing
├── log_disposition(Reception)
└── QueueManager::insert_or_unwind()
```

### Implementation sketch

```rust
// crates/kumod/src/http_server/inject_v1.rs (new function)
async fn apply_header_metadata(
    recip: &Recipient,
    message: &Message,
) -> anyhow::Result<()> {
    if recip.header_metadata.is_empty() {
        return Ok(());
    }
    for (name, value) in &recip.header_metadata {
        validate_header_name(name)?;       // ◄── reject illegal chars
        let serialized = serde_json::to_string(value)?;
        validate_header_body(&serialized)?; // ◄── reject CR/LF (header injection)
        message.prepend_header(Some(name), serialized.as_bytes()).await?;
    }
    Ok(())
}
```

Called from `process_recipient` at the marked position.

### Validation rules (security)

Both checks must run on every value:

1. **Header name**: regex `^[A-Za-z][A-Za-z0-9-]*$`. RFC 5322 `field-name` is stricter than this in some edge cases, but this regex is safe and rejects newline/control bytes that would enable header injection.

2. **Header body**: forbid bare `\r` or `\n` in the JSON-stringified output. `serde_json::to_string` does not emit raw newlines (it escapes them as `\n`), but a malicious string value containing newlines would be rendered as `"foo\nbar"` in the output, which contains the *escape sequence* `\n` (backslash-n), not a real newline. So in practice serde_json output is already safe — but explicit validation defends against future serializer changes.

### Wire size and throughput considerations

The per-recipient JSON blob is sent as part of the request body, which means:

- A 1KB header_metadata blob × 1000 recipients = 1MB extra request size
- That data is parsed once by `axum`'s JSON layer into the `InjectV1Request` struct (one-shot)
- The data lives as a `BTreeMap<String, Value>` per recipient until `apply_header_metadata` runs
- After `apply_header_metadata`, the value is `serde_json::to_string`ed into a fresh `String` and prepended to the message; the original `Value` can be dropped

`serde_json::to_string` is fast (low single-digit microseconds for sub-1KB objects). Expect cost on the order of **microseconds per recipient**, much cheaper than the template-rendering alternative. For 1000 recipients with a 500-byte header_metadata each, the entire feature adds a few milliseconds of total CPU.

Memory: O(sum of all header_metadata sizes) until expansion, then O(0) after each recipient is processed.

### Comparison with alternatives

| Approach | Pros | Cons |
|---|---|---|
| **`headers["X-Foo"]` with `{{ tracking \| tojson }}` substitution** | Works today; no new code | Per-recipient template parse + render; verbose; user must remember `tojson` |
| **Lua `http_message_generated` hook + `prepend_header`** | Works today; full flexibility | Forces user to write policy; data must come from request meta or external source |
| **Existing `trace_headers.include_meta_names`** | Built-in tracing semantics; FBL-aware | Per-message (not per-recipient at the API level); base64-wrapped; restricted to data already in `meta` |
| **Proposed `header_metadata`** | Per-recipient; first-class; cheap; no template overhead; cannot accidentally collide with subject/body templates | Adds new API surface; requires schema migration in `kumo-api-types` |

### Edge cases worth deciding before coding

These are the choices a reviewer needs to weigh in on before implementation:

1. **Folding behavior**: long header values are usually folded with `\r\n\t` continuation lines. JSON is a single line by definition. Should we fold automatically (per RFC 5322 max-line-length 998 octets) or leave it to `prepend_header`? Looking at `mailparsing::Header::new_unstructured` for reference behavior is the right next step.

2. **Encoding of non-ASCII**: do we need RFC 2047 encoded-word encoding for non-ASCII bytes in header values? `serde_json::to_string` will emit `\uXXXX` escapes for non-ASCII strings *inside* the JSON, so the on-wire bytes are 7-bit ASCII even for Unicode payloads. This is probably fine; document it.

3. **Conflict with `headers` map**: if both `request.content.headers["X-Foo"]` and `recipient.header_metadata["X-Foo"]` are set, what wins? Proposed: **`prepend_header` adds an additional header, doesn't replace.** RFC 5322 permits multiple headers with the same name in some cases, but for tracking headers the user almost certainly wants a single canonical value. **Proposed semantics: `header_metadata` overrides — implement by deleting any existing header of the same name first.** Document this clearly.

4. **Visibility in `http_message_generated`**: should the Lua callback see these headers? **No** — the callback runs *before* `apply_header_metadata` so it sees the message in its pre-injection state. This makes the values immutable from policy's perspective, which is the correct security default for tracking metadata.

5. **Logging**: should the disposition log capture the keys (without values) for observability? Probably yes; a Splunk/Grafana dashboard for "what tracking headers got injected per tenant" is plausible.

6. **`deferred_generation` interaction**: when `deferred_generation: true`, the request is serialized as the message data and re-parsed at expansion time. This means `header_metadata` must serialize cleanly through `serde_json` — which it does, since it already is JSON. No special handling needed; one integration test should confirm.

### Test plan summary

- **Unit tests** in `inject_v1.rs` for `apply_header_metadata`:
  - Single recipient, single key — header appears with stringified JSON
  - Multiple recipients with disjoint keys — each gets only their own headers
  - Empty `header_metadata` — no headers added, no errors
  - Invalid header name (`X Foo` with space, `X:Foo`, empty) — error
  - Conflicting key with `headers` map — header_metadata wins
  - Non-string JSON values (numbers, booleans, nested objects, arrays) — all serialize correctly
- **Integration test** under `crates/integration-tests/`: full end-to-end inject, scrape spool, verify generated message has the expected `X-Customer-Profile: {...}` header with byte-exact JSON content.
- **OpenAPI** schema regen: `./docs/update-openapi.sh`. Confirm new `header_metadata` field appears with proper schema.

### Out of scope for this design

- Encrypting header values — caller can encrypt before injection if needed; doing it server-side is a separate feature.
- Conditional headers based on substitution values — that's what the existing `headers` template path is for.
- Per-tenant header policy enforcement — should be a Lua policy concern, not API surface.

---

## Where to read what

| Topic | File:line |
|---|---|
| HTTP route definition | `inject_v1.rs:1231` (`inject_v1`) |
| Request struct | `inject_v1.rs:136` (`InjectV1Request`) |
| Recipient struct | `inject_v1.rs:103` (`Recipient`) |
| Content union | `inject_v1.rs:393` (`Content`) |
| Template compile (one-time) | `inject_v1.rs:627` (`InjectV1Request::compile`) |
| Per-recipient render | `inject_v1.rs:484` (`Compiled::expand_for_recip`) |
| Per-recipient pipeline | `inject_v1.rs:818` (`process_recipient`) |
| Top-level pipeline | `inject_v1.rs:968` (`inject_v1_impl`) |
| Deferred-generation queue | `inject_v1.rs:892` (`queue_deferred`) + `:1280` (`HttpInjectionGeneratorDispatcher`) |
| Lua event signature | `inject_v1.rs:38` (`HTTP_MESSAGE_GENERATED`) |
| Trace headers (existing comparable feature) | `smtp_server.rs:301-384` (`TraceHeaders`) |
| Template engine | `crates/kumo-template/src/lib.rs` |
| Message metadata | `crates/message/src/message.rs:289` (`MetaData`) |
