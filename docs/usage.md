# Harbor Usage Guide

[Project README](../README.md) | [简体中文](usage.zh-CN.md) | English

`Harbor` is a Rust crawler runtime. Its default single-process topology uses the in-memory
Scheduler, HTTP downloader, middleware hooks, async Spider handlers, CSS healing, explicit AI
selectors, and local JSONL item output. `halo-harbor-contrib` provides Redis, MySQL and PostgreSQL Schedulers and distributed
middleware while preserving the same Engine contract. The runtime includes Task and Trace initialization,
capability-aware Scheduler claims, and deterministic response charset decoding.

See the [architecture and feature overview](architecture.md) for the complete runtime model,
current capabilities, and extension boundaries.

In your application's `Cargo.toml`, select the dependencies you need below. Keep the leading
`=` on each Harbor version to use the exact releases targeted by this guide, rather than
automatically selecting a different patch version.

```toml
[dependencies]
halo = { package = "halo-harbor", version = "=0.4.14" }
halo_harbor_contrib = { package = "halo-harbor-contrib", version = "=0.7.14", features = ["redis"] }
worker = { package = "halo-harbor-worker", version = "=0.5.14" }
macros = { package = "halo-harbor-macros", version = "=0.2.0" }
# Item derives and JSON responses.
serde = { version = "1", features = ["derive"] }
serde_json = "1"
# Log Worker validation and initialization errors in the application.
tracing-subscriber = { version = "0.3", default-features = false, features = ["fmt"] }
# The custom Load example uses Tokio channels.
tokio = { version = "1", features = ["macros", "rt", "fs", "signal", "sync"] }
```

HTTP, Memory, Rules and local JSONL need no extra features on `halo` or `worker`.
The Worker example above selects Redis. Combine the features you need in one array per dependency:

| Use case | Dependency | Features |
|---|---|---|
| Browser navigation, waiting, scrolling or login | `halo` locally or `worker` for the Worker | `["browser"]` |
| AI extraction | `halo` locally or `worker` for the Worker | `["ai"]` and inject a provider with `.with_ai(openai)` |
| Request execution spans | `halo` locally or `worker` for the Worker | `["runtime-tracing"]` and select sampling with `.with_tracing(...)` |
| Redis queues, storage, deduplication or rate limiting | `halo_harbor_contrib` | `["redis"]` |
| Shared browser cookies in Redis | `halo_harbor_contrib` | `["redis", "browser"]` and `browser` on the Worker |
| MySQL or PostgreSQL scheduler | `halo_harbor_contrib` | `["mysql"]` or `["postgres"]` |

`worker` forwards the selected features to the core. A producer that validates the DSL also needs
the features used by the entire graph. For example, the EastMoney rules need `browser` for detail
pages even though the list uses HTTP. Validation rejects missing features before execution.
Enable Browser mode on the scheduler as well to claim Browser Requests.

Use `halo::harbor::...` for core APIs, `halo_harbor_contrib::...` for contrib implementations,
and `worker::...` for the Worker wrapper. The crates are independent; contrib and Worker are not
re-exported from `halo`.

Import `halo::harbor::async_trait` from Harbor 0.3 or later. For `Middleware`, `AttachmentDownloader`, and `Load`, annotate the impl with
`#[async_trait]`. No separate dependency on `async-trait` is required. Keep the returned
futures `Send`; do not use `?Send`.

## Quick Start

The complete code-mode example is in [examples/src/bin/basic.rs](../examples/src/bin/basic.rs). It
defines a Spider with the `#[macros::harbor]` macro, extracts an Item, and runs an Engine:

```bash
cargo run -p examples --bin basic
```

The `halo-harbor-worker` crate provides a long-running Worker library. The application injects a
Scheduler with `worker::Engine::with_scheduler(...)`; the Worker does not select a backend or read
Scheduler settings from environment variables. Registration, heartbeat, claiming, recovery, and
settlement belong to the injected Scheduler backend.

The macro supplies the internal event sender, so application code only defines Spider fields and
handlers. Build a core Engine with `engine::Engine::new().with_spider(...).build()`, or use
`worker::Engine` for a long-running Worker service. Both use `start().await` or `run().await` and
remain alive while waiting for new Scheduler work; stop them with Ctrl-C or SIGTERM.

### Worker service example

For a Rules Worker, `worker::Engine` provides the long-running service. It receives task configurations
from `Load`, uses the injected Scheduler for Request execution, and stays alive while the queues are
empty. The complete compilable example is
[`examples/src/bin/worker.rs`](../examples/src/bin/worker.rs):

```rust
use std::env;

use halo::harbor::net;
use halo_harbor_contrib::load::redis::Redis as RedisLoad;
use halo_harbor_contrib::scheduler::redis::Redis;
use worker::{Config, Engine};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Skip this if the application already installed a subscriber.
    tracing_subscriber::fmt().init();
    let redis_url = env::var("HARBOR_REDIS_URL")
        .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let scheduler = Redis::new(redis_url.clone())?
        .with_namespace("harbor")?
        .with_worker_id("worker-01")?
        .with_worker_host("worker-host")?
        .with_worker_version("worker-example")?
        .with_limit(2)? // A new Worker claims at most 2 Requests at a time.
        .with_modes([net::Mode::Http])?;
    let load = RedisLoad::new(redis_url, "harbor:task-config")?;

    // Multiple claims can fill up to 8 execution slots.
    Engine::new(Config { concurrency: 8, ..Config::default() })
        .with_scheduler(scheduler)
        .with_load(load)
        .run()
        .await?;
    Ok(())
}
```

The Cron or task producer writes validated `load::Message` values to the
`harbor:task-config` Redis list. The Worker consumes a configuration, creates its Trace and initial
Requests, and then claims Requests through the injected Scheduler. It does not create tasks itself.
Use a unique Worker ID for every online process. Stop it with Ctrl-C or SIGTERM.

For `url: {from: "$vals.entry"}`, put the absolute URL in `message.snapshot.params["entry"]` before
submission. `Message::validate()` and Redis Load's `push` check every start URL, `vals` reference,
and header, cookie and body template. Invalid configurations never enter the Redis list.

Run these commands in separate terminals from the workspace root using the same Redis instance:

```bash
# Terminal 1: leave the Worker running.
cargo run -p examples --features redis --bin worker

# Terminal 2: submit one configuration with a fresh trace ID.
cargo run -p examples --features redis --bin submit
```

The [producer](../examples/src/bin/submit.rs) loads [rules-worker.yaml](../examples/rules-worker.yaml).
Check `./data/items/output/example_page/*.jsonl`. On initialization failure, inspect the logged
`task_id`, `trace_id` and `phase`, correct the configuration and submit again.

Omit `fn` on an Item edge to use the built-in `item` handler. For `fn: save`, inject a Spider
that registers `save` using `.with_spider(...)`, as in the [newspaper example](../examples/src/bin/rules.rs).
For AI selectors use `worker::Engine::new(config).with_ai(openai)`. Use separate configuration and
Request queues for Workers with different parsing capabilities. Capture modes only select HTTP or
Browser. On the core Engine, use `.with_rules(rules)` for a fixed DSL or `.with_load(load)` for
dynamic configurations. The static builder has no `with_load` method. Calling `with_rules` after
`with_load` fails at startup before the first configuration is read. Use `.with_load(load)` on the
Worker to receive configurations from a queue.

Configure capture modes only on the Scheduler. Memory, Redis, MySQL and PostgreSQL claim only
HTTP requests by default. `.with_modes([...])?` replaces the set, removes duplicates and rejects
an empty list immediately. Pass the Scheduler to the Worker with `.with_scheduler(scheduler)`.
Omit it to use the default Memory scheduler.

Loaded tasks use the first configured Store topic in
this order: DSL `spider.topic`, Engine `.with_topic(...)`, DSL `spider.name`. Static Rules use the same order.

`with_modes(...)` selects eligible capture modes, not attachment downloads. With `Http::new()`,
declare only `[Mode::Http]`. To handle both HTTP and Browser, enable `browser` and use a Downloader
that supports both. Page content does not trigger automatic mode switching.

In a custom Downloader, return `downloader::Error::UnsupportedMode` only for an unsupported capture
mode. The Worker stops reading configurations and claiming Requests, releases this Request and any
unstarted work, drains active work, then returns the error. Release consumes neither retry nor requeue
budget and records no execution failure. Correct the configuration before restarting. The same Worker
ID remains eligible. A Memory queue does not survive a process restart.

In a custom `Load::load()`, wait when the queue is temporarily empty. Returning `Ok(None)` ends
configuration reads, but the Worker keeps claiming Requests. Returning `Ok(Some(message))` consumes
the message; validation or initialization failures do not reinsert it. On shutdown, the Worker stops
reading new configurations and waits for any configuration already returned to finish initialization.

If the application already uses a Tokio channel, send configurations through it and schedule
Requests with Memory:

```rust
use halo::harbor::{Memory, async_trait};
use halo::harbor::load::{Error, Load, Message};
use tokio::sync::{Mutex, mpsc};

struct Queue(Mutex<mpsc::Receiver<Message>>);

#[async_trait]
impl Load for Queue {
    async fn load(&self) -> Result<Option<Message>, Error> {
        // An empty channel waits. Only a closed, drained channel returns None.
        Ok(self.0.lock().await.recv().await)
    }
}

// Keep the sender to submit validated messages.
let (sender, receiver) = mpsc::channel(16);
// Share the queue with the Worker and keep a handle for cleanup.
let scheduler = Memory::new();
let engine = worker::Engine::new(worker::Config::default())
    .with_scheduler(scheduler.clone())
    .with_load(Queue(Mutex::new(receiver)));
```

Choose the cleanup interval in your application. For two days of retention, call
`scheduler.cleanup(now_millis - 2 * 86_400_000)` from your periodic task, where `now_millis` is
the current Unix timestamp in milliseconds. Cleanup skips queued and processing Requests and
removes a Request only if every version completed strictly before the cutoff. It returns the
number of distinct Requests removed without resetting cumulative done or failed counts.
Calling `Memory::new()` again creates an independent queue.

Before restarting a Redis, MySQL or PostgreSQL Worker with the same ID, confirm that the old
Worker is offline. Registration is blocked while it still owns processing Requests, even if the new
Worker supports different capture modes. Run `scheduler.recover_worker("worker-01").await?` on
another open scheduler, then retry registration. You do not need to wait for another Worker to finish
the recovered Requests. Heartbeat and lease expiration alone do not recover Requests.

For code mode with the default Memory Scheduler, each start creates one Trace from
`Spider.name`: a new `trace_id`, an immutable Trace Snapshot, and the initial Requests. A remote
Scheduler can declare that it consumes an existing run; in that code-mode path Engine neither
creates a local Trace nor calls `Spider.start()`. Persisted code Requests contain only the stable
node name, and the Worker resolves that node through its local Spider registry.
`Request::new()` only constructs a Request specification, so its `task_id / trace_id` remain empty
until a Trace or current Tx context binds them. `Scheduler::init` and `Scheduler::push` reject an
unbound Request; queued Snapshots, claims, retries, and recovery always carry both identities and a
real Trace Snapshot. Code mode uses a Trace Snapshot whose `dsl` is empty rather than omitting Trace.

Rules startup validates the configuration and runs `before_scheduler` on the initial Requests.
`Scheduler::init` stores the Trace Snapshot and accepted Requests atomically, even if all Requests
were skipped. A transient retry of this write reuses the prepared batch. Later Requests submitted
through `Tx` run the same hooks before `Scheduler::push`.

Configure a Request with `with_*` methods. The `detail` handler must be registered on the Spider:

```rust
use halo::harbor::Request;

let request = Request::new("https://example.com/detail/1")?
    .with_node("detail")
    .with_header("Accept", "text/html")?
    .with_timeout(10_000) // Download timeout in milliseconds.
    .with_max_body_bytes(1024 * 1024)
    .with_val("source", "news")
    .with_retry(3, [1_000, 3_000]) // Retry a failed stage on this Worker.
    .with_requeue_limit(2); // At most two requeues after failure.
self.tx.request(vec![request]).await?;
```

Stage retries stop on success and do not increase `requeue_count`. Backoff is in milliseconds;
the last value repeats. Only the Scheduler maintains `requeue_count`. In the DSL, configure
`requeue_limit` on `spider.start[*]` or `graph.edges[*].request` (default 0, maximum 128).
The initial execution does not count as a requeue.

Without an explicit download retry policy, GET, HEAD, PUT, DELETE and OPTIONS retry transient
network errors and HTTP 408, 429, 500, 502, 503, 504, 509 and 512 through 599 (including 514).
The Worker makes up to three additional attempts after 1, 3 and 5 seconds. A valid `Retry-After`
(seconds or an HTTP date) can extend the wait. POST and PATCH require explicit opt-in; only
enable retries when it is safe to replay the request. Parsing and Item submission do not inherit
these defaults.

Each fetch attempt runs `before_download` on a fresh copy of the claimed Request. Retries wait for
backoff before acquiring a new `rate_limit` permit. Set any custom request parameters on every attempt;
changes made by middleware on a previous attempt do not carry over.

Set `error_download` on a start or child request to override the policy. This example retries
only HTTP 429 and 503 and waits at least two seconds before the first retry:

```yaml
middlewares:
  - hook: error_download
    name: retry
    args:
      count: 2
      backoff: [2000, 5000]
      statuses: [429, 503]
```

`statuses` replaces the built-in list. Omit it to keep that list or use `[]` to disable only
HTTP status retries. Set `count: 0` or `skip: true` on the retry instance to disable download
retries. An unlisted error status such as 404 or an exhausted retry budget fails the Request
at `after_download.validate` without parsing. Only the final failure increments the node's
`download` counter. Use `before_parse` for content checks; return `Next::Skip` to record a filter.

Set separate budgets in the `middlewares` of a start request or an edge request:

```yaml
middlewares:
  # Retry only the failing selector twice, after 100 ms and 300 ms.
  - name: retry
    hook: error_selector
    args: {count: 2, backoff: [100, 300]}
  # Retry a later parse failure once on the same Response, after 500 ms.
  - name: retry
    hook: error_parse
    args: {count: 1, backoff: [500]}
```

Both budgets default to zero. `with_retry(...)` or a `retry` without a `hook` sets the same
parameters for each stage, with independent counters. Single-node previews never retry.

- `error_selector` counts retries per selector and per row. Execution errors retry only the
  failed selector, leaving successful dependencies intact. A miss tries the next selector,
  then the field's `default`. Exhaustion fails the Request without spending `error_parse`
  retries. `requeue_limit` still controls whether the Scheduler requeues the Request.
- `error_parse` reruns the entire parse on the same Response without fetching it again.
  Fields and selector budgets start fresh, so the model may be called again.
  A `before_item.validate` rejection filters just that Item and triggers neither retry.

With `requeue_limit: 1`, the first settled failure requeues the Request with `requeue_count=1`:

- Memory allows its only Worker, `local`, to claim it again.
- Redis, MySQL and PostgreSQL exclude every Worker ID that failed this Request. If A is the
  only Worker, the Request stays `pending` until B joins the same queue with a matching download
  mode. Restarting A with the same ID does not restore eligibility. Waiting consumes no further
  budget. If B fails, the Request becomes `failed`.

For a persistent queue with only one Worker, use `with_retry(...)` for local stage retries and
leave `requeue_limit` at 0 unless another Worker can take over.

### Persistent Worker acceptance

With the same Rules configuration and Redis Scheduler, forcibly stopping a Worker leaves its unsettled
Requests in Redis. After an external health check marks the old Worker offline, another open Scheduler can
call `recover_worker("worker-01")`; starting Worker 02 then consumes the recovered Requests without
re-executing Requests that were already completed.

The real acceptance run also covered failure requeueing. With `requeue_limit: 1`, the first failure on
Worker 01 returned the Request to the queue with `requeue_count=1`, and Worker 02 claimed it. A second
failure moved the Request to `state = 3` and incremented the node's `download` failure counter. The
failed Request was never reported as successful.

In the real Redis run, one Request was recovered after Worker 01 crashed and Worker 02 drained both the
ready and processing queues. The restart scenario produced 420 successful Request completions. The failure
scenario performed one requeue and then reached the expected terminal failure.

Check output, not just successful settlements. The EastMoney example reads two pages of three funds
per Trace and emits one Item per detail page. Check `ranking.done=2`, `detail.done=6` and `items.done=6`
per `trace_id`, then match each Item to a detail by `request_id` and fund code. Eight Traces should
produce 64 Requests and 48 Items. The same funds can appear in different Traces.

Use `Request.vals` before downloading. `Response::new` inherits these values. The
`after_download` and `before_parse` hooks can update or remove business fields in
`Response.vals`. Both `response.follow()` and Rules `$vals` use the updated values.
Tx does not restore fields removed by these hooks.

Use `.with_kwarg("key", value)` for parameters scoped to the current Request and read them
from `response.kwargs`. `response.follow()` does not propagate `kwargs`. Use `.with_val("key", value)`
to pass business values to the next node.

`response.follow()` creates a bodyless GET. Same-origin links inherit ordinary headers such as
`Accept`, but not body headers, `Range`, `If-Range` or other conditional request headers.
Set `.with_header("Range", "bytes=0-31")?` on the new Request to request a partial response.
Cross-origin links inherit no request headers. Cookies are matched against the target URL.

Use the final response URL as the base for page links:

```rust
// Resolve a URL without creating a Request.
let url = response.url_join("/detail/1")?;

// Follow a link with the current task_id, trace_id, and vals.
let next = response.follow("/detail/1")?.with_node("detail");
self.tx.request(vec![next]).await?;
```

## Deployment Notes

Harbor does not start Redis, MySQL, PostgreSQL, Chrome, or WebDriver for the application. Prepare the
required services before starting the Engine and construct the selected Scheduler explicitly in the
application. `CRAWLER_REDIS_URL`, `CRAWLER_MYSQL_URL`, and `CRAWLER_POSTGRES_URL` are useful test or
launcher variables, but Harbor does not select a backend from environment variables by itself.

### Service requirements

- Memory Scheduler needs no external service. Mount a writable directory when the default JSONL Store
  must survive a process or container restart.
- Redis Scheduler requires one Redis 7+ standalone primary. Redis Cluster is not supported by the
  current multi-key Lua transitions. For durable queues, enable AOF and use `noeviction`; mount the
  Redis data directory so the persistence settings are meaningful.
- Redis-backed Dedup requires RedisBloom. Redis Stack includes it; a plain `redis:7-alpine` image
  is enough for the Redis Scheduler and Redis Store, but fails when the Redis Dedup Middleware calls
  `BF.EXISTS`, `BF.INFO` or `BF.INSERT`.
- MySQL Scheduler requires MySQL 9 and PostgreSQL Scheduler requires PostgreSQL 17. Install the
  matching schema before opening the Scheduler:

  ```bash
  mysql --protocol=tcp -h 127.0.0.1 -u crawler -p harbor \
    < contrib/sql/mysql/schema.sql

  psql "$CRAWLER_POSTGRES_URL" -f contrib/sql/postgres/schema.sql
  ```

  `open()` validates the schema but does not create tables. Retain `completions` records for
  pending and processing Requests.

### Docker examples

These commands are development examples; use private networks, secrets, volumes, and restricted
ports in production:

```bash
docker run -d --name harbor-redis \
  -p 6379:6379 \
  -v harbor-redis-data:/data \
  redis/redis-stack-server:7.4.0-v8 \
  redis-stack-server --appendonly yes --maxmemory-policy noeviction

docker run -d --name harbor-mysql \
  -e MYSQL_ROOT_PASSWORD='change-me' \
  -e MYSQL_USER=crawler \
  -e MYSQL_PASSWORD='change-me' \
  -e MYSQL_DATABASE=harbor \
  -p 3306:3306 \
  -v harbor-mysql-data:/var/lib/mysql \
  mysql:9.7

docker run -d --name harbor-postgres \
  -e POSTGRES_PASSWORD='change-me' \
  -e POSTGRES_DB=harbor \
  -p 5432:5432 \
  -v harbor-postgres-data:/var/lib/postgresql/data \
  postgres:17
```

If the Worker also runs inside Docker, `127.0.0.1` means the Worker container itself. Use the
Compose service name or an internal DNS name in the Scheduler DSN, for example
`redis://harbor-redis:6379` or `mysql://crawler:password@harbor-mysql:3306/harbor`.
Do not commit passwords or tokens in source code or image layers.

### Worker and local files

Each active Worker must use a unique stable Worker ID. Do not start two online processes with the
same ID. On SIGINT (Ctrl-C) or SIGTERM, the Worker stops loading configurations and starting new
claims. It waits for a pending claim and finishes claimed Requests, including their configured
retries, Item submissions and settlement, before closing the Scheduler. Shutdown alone does not
release or requeue a Request. A retry with 60 seconds of backoff remaining still waits those 60
seconds. Allow enough termination time for backoff, `Retry-After`, rate limits and processing.
Avoid `SIGKILL` for normal deployments.

Mount the configured JSONL directory,
including `data/items/snapshots`, on persistent storage when Item output or manual recovery files
must survive container replacement.

Browser mode additionally needs a compatible Chrome/Chromium and WebDriver reachable by the Worker.
HTTP-only deployments do not need either dependency. Browser Sessions are Worker-local temporary
state; cookies and browser processes are not recovered from a Scheduler after a Worker restart.

## Redis Scheduler

`halo_harbor_contrib::scheduler::redis::Redis` is a complete implementation of the core `Scheduler` and `Init`
contracts. In code mode, Redis, MySQL and PostgreSQL consume existing Requests instead of calling
`start_urls` at startup. This consumer waits on an empty queue. For Rules tasks, use
`worker::Engine::new(config).with_load(load)` to consume dynamic configurations or the core
`halo::harbor::engine::Engine::new().with_rules(rules)` to supply a fixed DSL.

`worker::Config.concurrency` caps concurrent Requests. Set the per-claim limit on the Memory,
Redis, MySQL or PostgreSQL scheduler with `.with_limit(n)?`. It defaults to 5 and must be positive.
The Engine claims at most `min(free slots, scheduler.limit())` per call. With 8 slots and a limit
of 2, four claims can fill the Worker. If 7 slots are busy, the next claim can take only 1 Request.

Persistent schedulers use the configured limit only on first registration. The same Worker ID
immediately uses the stored limit on restart. Heartbeats refresh it during execution.
Direct calls to `next_requests(n)` also respect the current scheduler limit.

```rust
use halo_harbor_contrib::scheduler::redis::Redis;
use halo::harbor::{engine, net};

let scheduler = Redis::new("redis://127.0.0.1:6379")?
    .with_namespace("crawler")?
    .with_worker_id("worker-01")?
    .with_worker_host("crawler-node-01")?
    .with_worker_version("1.0.0")?
    .with_modes([net::Mode::Http])?;

let mut engine = engine::Engine::new()
    .with_scheduler(scheduler)
    .with_spider(BasicSpider::new())
    .build();

engine.start().await?; // Runs until SIGINT or SIGTERM, then drains accepted work.
```

Worker ID, host, version, and modes are Scheduler configuration. `open(concurrency)` registers them,
starts the heartbeat, and rejects a duplicate ID that is still online. Heartbeat failure pauses only
future claims and retries until recovery; already claimed Requests continue normally. Normal `close()`
waits for the heartbeat task to stop before attempting the explicit offline update, so no later heartbeat
can follow that update. A failed update is logged and the registration then expires through heartbeat
timeout. If `close()` is cancelled while waiting for heartbeat shutdown or the offline response, the
connection, registration token, and stop state remain available; another `close()` continues shutdown.
All Redis keys are isolated by the selected namespace,
and closing never deletes queued work. Redis stores Trace Snapshots, Request state, mode-scoped processing
leases, settlements, and statistics. Each `processing:<mode>` ZSET is the only active
execution-lease projection and uses `lease_time` as its score; the Request Hash remains the
authoritative state. Item persistence is a separate `item::Store` dependency and never enters the
Redis Scheduler. Each Engine run binds exactly one Store at startup: use `.with_store(store)` to replace
the default JSONL implementation. Store routing, Store registries, per-Task Store selection, and
`persister_id` are not part of the runtime contract.
Repeated `open` calls in one lifecycle are idempotent only with the same concurrency; a different value
is rejected until `close()` starts a new lifecycle.

Worker and namespace settings remain frozen from the first registration attempt until registration is
confirmed or `close()` explicitly abandons it. This keeps cancellation retries bound to the same Worker
identity and namespace.

Redis bounds recurring claim maintenance: one `next_requests` call inspects at most 64 processing
records per mode (128 across both modes), and promotes and
inspects at most 128 delayed Requests
for each requested mode. Missing per-Request records found while recovering, promoting, inspecting,
or selecting work have their dangling indexes removed. A valid processing Hash repairs a stale score
or misplaced mode projection without consuming a retry; an invalid Hash or queue record is removed
from active indexes and moved to terminal failure with a completion record. Neither blocks later valid
Requests. Before returning a claim, the Worker recalculates the immutable Request Snapshot hash;
a mismatch follows the same recovery path and is never executed. A verified Snapshot requeue limit
cannot be overridden by the mutable Hash, and a failed recovery cannot withhold valid Requests from
the same claim. A corrupt shared index type instead fails the claim explicitly before state mutation.
A Request Snapshot accepts `requeue_limit` within `0..=128`; it is the maximum number of times a
failed Request may be re-enqueued. `0` means one execution with no re-enqueue, while `1` means one
re-enqueue and at most two executions. The immutable Snapshot value controls recovery;
the mutable Hash cannot increase the limit.

Failed-Worker eligibility is projected into a mode-scoped `pending_exclusions` ZSET. Ready selection
checks at most 128 excluded members per call and may return a temporary empty claim while it advances
a per-mode cursor containing the latest inspected ready-event revision and excluded ready member.
Every transition into a ready queue publishes an event to `ready_events:<mode>`. Before resuming after
the saved member, claim inspects later events for that mode. Only a new ready Request that sorts before
the saved member and is eligible for the current Worker resets the scan; lower-priority and cross-mode
ready writes preserve its progress. Selection never bypasses an unresolved higher-priority prefix or
mode. Pending checks compare the queued count with the Worker's indexed exclusions, so they do not
scan an entire backlog inside one Redis Lua invocation.

This release supports one Redis 7+ standalone primary only. It does not support Redis Cluster: the
multi-key Lua transitions rely on single-instance atomicity, so Cluster will be a separate Scheduler
design. For durable use, enable AOF (`appendonly yes`) and set `maxmemory-policy noeviction`.
`appendfsync` is an operator choice between stronger durability and write throughput/latency (for
example, `always` versus `everysec`).

## MySQL and PostgreSQL Schedulers

Both SQL backends support `.with_namespace("rules")?` before opening. The namespace defaults to
`crawler`, must not be blank or contain control characters, and is limited to 128 bytes.
Use `scheduler.namespace()` to inspect it. For example, pair the Load key `harbor:tasks:rules`
with namespace `rules` and use `harbor:tasks:news` with `news` for a custom parser.
Load keys and Item topics are configured separately.

Only `requests` and `queues` carry the SQL namespace. Worker, Trace and Request IDs remain unique
across the database. Release, retry and offline recovery preserve the original queue. Run
`recover_worker` from that namespace before reusing a Worker ID, even when moving queues.
Failed completions (`state = 3`) exclude previous Workers. Recovery records a failure only for
acknowledged work, not for unacknowledged claims.

Enable the `postgres` or `mysql` feature on `halo_harbor_contrib`. Apply the corresponding
[PostgreSQL](../contrib/sql/postgres/schema.sql) or [MySQL](../contrib/sql/mysql/schema.sql)
schema. Set a unique Worker ID, host and version before starting either scheduler.
For PostgreSQL 17, pass this scheduler to `.with_scheduler(scheduler)`:

```rust
use halo_harbor_contrib::scheduler::postgres::Postgres;

let scheduler = Postgres::new(postgres_url)?
    .with_namespace("rules")?
    .with_worker_id("rules-02")?
    .with_worker_host("crawler-02")?
    .with_worker_version(env!("CARGO_PKG_VERSION"))?;
```

For MySQL 9:

```rust
use halo_harbor_contrib::scheduler::mysql::MySql;
use halo::harbor::{engine, net};

let scheduler = MySql::new("mysql://crawler:secret@127.0.0.1:3306/crawler")?
    .with_namespace("rules")?
    .with_worker_id("worker-01")?
    .with_worker_host("crawler-node-01")?
    .with_worker_version("1.0.0")?
    .with_modes([net::Mode::Http])?;

let mut engine = engine::Engine::new()
    .with_scheduler(scheduler)
    .with_spider(BasicSpider::new())
    .build();

engine.start().await?;
```

Operators explicitly install [contrib/sql/mysql/schema.sql](../contrib/sql/mysql/schema.sql).
`MySql::open()` never executes DDL. It creates the pool, validates the six required tables, all
operational column types and nullability, NO PAD `utf8mb4_0900_bin` identity/contract text, `InnoDB`,
and full-column atomicity-critical unique keys, then registers the Worker and starts its heartbeat.
Connections use `READ COMMITTED`. Claim scans priority/FIFO candidates with a keyset cursor and locks
each authoritative Request with `FOR UPDATE OF r SKIP LOCKED`. A locked prefix is skipped and scanning
continues until the requested limit is filled or no eligible candidate remains. Claim, lease recovery,
ack/release, lease refresh, success/failure settlement, statistics merging, and retry enqueueing use
database transactions.

`requests.snapshot` stores the immutable JSON Snapshot and `snapshot_hash` stores its 32-byte
SHA-256. Every transition back into `queues` receives a new auto-increment `sequence`, preserving the
same priority-then-FIFO semantics as Redis. `created_time / updated_time` are `DATETIME(3)` for
operations and inspection; runtime timestamps such as `lease_time`, `next_time`, and
`start_time / end_time` remain integer milliseconds across Scheduler implementations.

The MySQL Scheduler connects directly to its DSN database and does not pass through another service.
Both Redis and MySQL are replaceable Scheduler assemblies; Items still go to the independently
configured Worker Store.

## Custom Scheduler

Inject the scheduler with `.with_scheduler(queue)` in code mode, static Rules, or a Worker
using `Load`. The type must satisfy `Scheduler + Init + Send + Sync + 'static`.
Implement [`Scheduler`](../src/scheduler/contract.rs) and [`Init`](../src/scheduler/init.rs)
using native `async fn` without `#[async_trait]`. Returned futures must be `Send`.
The scheduler manages Traces and Requests. `Load` reads task configurations; `Store` saves Items.

**12 required methods**

The table omits `&self`. Async calls return the indicated value or `()` on success.
Propagate `scheduler::Error` on failure. A storage error is not an empty queue.

| Method | When to use it and what to return |
| --- | --- |
| `open(concurrency)` | Acquire resources at startup. The argument is execution concurrency, not the claim batch size. |
| `Init::init(trace_id, snapshot, requests)` | Check task and Trace identity. Read `snapshot.initial_stats()` before serialization for URL filters and `before_scheduler` filter, dedup and validation skips. Save these counters, the snapshot and initial Requests atomically, once per Trace, even for an empty batch. |
| `push(payload)` | Enqueue only `payload.requests`. Replaying an ID with the same initial snapshot is a no-op. Reject the entire batch on any conflict. |
| `trace(trace_id)` | Return `Some(snapshot)`, or `None` only if the record is absent. |
| `next_requests(limit)` | Atomically claim and restore at most `limit` eligible Requests for this Worker and its capture modes. Bind the owner and version. Return an empty `Vec` when none are ready; the Worker keeps waiting. |
| `has_pending_requests()` | Count processing Requests in the Worker's modes and eligible queued Requests, including delayed ones. Return `false` if only queued Requests excluding this Worker remain. |
| `ack(&payload)` | Confirm the Engine accepted the claim. This does not mark the Request successful. |
| `release(&payload)` | Give up the claim without consuming the requeue budget. |
| `refresh_lease(&payload)` | Renew only a confirmed claim still owned by this Worker. Implement this method even for a backend without leases. |
| `success(&payload)` | Settle success and merge statistics once, even if settlement is replayed. |
| `failure(&payload)` | Settle failure and merge statistics once. The remaining requeue budget decides whether to requeue or fail permanently. A requeued Request waits if no Worker is eligible. |
| `close()` | Release resources on shutdown without changing settled results. |

When calling the Scheduler directly, build a [`Payload`](../src/payload/contract.rs) for the operation.
Custom backends call the matching validator before writing:

| Operation | Constructor | Backend validation |
| --- | --- | --- |
| `push` | `Payload::new().requests(requests)` | `validate_push()` |
| `ack` | `Payload::processing(&request)` | `validate_ack()` |
| `refresh_lease` | `Payload::processing(&request)` | `validate_refresh_lease()` |
| `release` | `Payload::processing(&request)` | `validate_release()` |
| `success` | `Payload::done(&request, start_time, end_time)` | `validate_success()` |
| `failure` | `Payload::failed(&request, start_time, end_time, error)` | `validate_failure()` |

Use the claimed `request` returned by `next_requests`. The constructors read `request.leased_by` and
the claim version and set the state. A single `Processing` payload without completion fields works for
acknowledgement, renewal and release. Settlement requires millisecond timestamps satisfying
`0 <= start_time <= end_time` and empty Request and Item lists. Failure also requires a nonempty `error`.
The backend must still check the Request ID, current Worker identity and claim version atomically with
each update to reject writes by a previous owner.

**4 methods with defaults**

| Method | Default | When to override |
| --- | --- | --- |
| `Init::initializes_run()` | `false` | Return `true` to start a local Spider in code mode without `Load`. |
| `lease()` | `None`, no renewal | Return `Some(Lease)` with a timeout and renewal interval for leased claims. |
| `limit()` | At most 5 per claim | Return the current positive per-claim limit or delegate to the wrapped scheduler. |
| `recover_worker(worker_id)` | Return an unsupported-operation error | For offline recovery, first verify the Worker is offline. Reclaim its Requests and return the number recovered. Lease expiry alone must not trigger recovery. |

- In code mode, `Memory` returns `true`: the Engine calls `init` with an empty batch before
  the Spider submits its starting Requests via `push`. Redis, MySQL and PostgreSQL return
  `false` and consume Requests already initialized.
- With static `.with_rules(...)` or a valid configuration from `.with_load(...)`, the framework
  passes the initial Requests and snapshot together to `init`. Do not parse the DSL or
  generate the starting Requests again inside the scheduler.
- When wrapping a scheduler, forward all unchanged methods to the same instance, including
  these four. For example, forwarding `refresh_lease` but omitting `lease` disables renewal.
  Preserve errors from the underlying implementation.

**Complete example: count actual claims**

Use the dependencies at the top of this guide. Put the following in `src/bin/scheduler.rs`.
This example uses an in-memory queue and a public book listing. No database is required.

```rust
use std::sync::atomic::{AtomicUsize, Ordering};

use halo::harbor::{
    Memory, Payload, Request, Response, Scheduler, item,
    scheduler::{Error, Init, Lease},
    selector::css,
    trace::Snapshot,
};

struct Queue {
    inner: Memory,
    claimed: AtomicUsize,
}

impl Init for Queue {
    // Let Memory decide whether the code-mode Spider starts a run.
    fn initializes_run(&self) -> bool {
        self.inner.initializes_run()
    }

    async fn init(
        &self,
        trace_id: String,
        snapshot: Snapshot,
        requests: Vec<Request>,
    ) -> Result<(), Error> {
        self.inner.init(trace_id, snapshot, requests).await
    }
}

impl Scheduler for Queue {
    async fn open(&self, concurrency: usize) -> Result<(), Error> {
        self.inner.open(concurrency).await
    }

    // Print the total after the underlying scheduler closes.
    async fn close(&self) -> Result<(), Error> {
        self.inner.close().await?;
        println!("claimed={}", self.claimed.load(Ordering::Relaxed));
        Ok(())
    }

    async fn push(&self, payload: Payload) -> Result<(), Error> {
        self.inner.push(payload).await
    }

    async fn trace(&self, trace_id: &str) -> Result<Option<Snapshot>, Error> {
        self.inner.trace(trace_id).await
    }

    async fn next_requests(&self, limit: usize) -> Result<Vec<Request>, Error> {
        let requests = self.inner.next_requests(limit).await?;
        // Count actual claims, not the requested limit or successful completions.
        self.claimed.fetch_add(requests.len(), Ordering::Relaxed);
        Ok(requests)
    }

    async fn has_pending_requests(&self) -> Result<bool, Error> {
        self.inner.has_pending_requests().await
    }

    async fn ack(&self, payload: &Payload) -> Result<(), Error> {
        self.inner.ack(payload).await
    }

    async fn release(&self, payload: &Payload) -> Result<(), Error> {
        self.inner.release(payload).await
    }

    async fn refresh_lease(&self, payload: &Payload) -> Result<(), Error> {
        self.inner.refresh_lease(payload).await
    }

    async fn success(&self, payload: &Payload) -> Result<(), Error> {
        self.inner.success(payload).await
    }

    async fn failure(&self, payload: &Payload) -> Result<(), Error> {
        self.inner.failure(payload).await
    }

    // Preserve backend policies even when the trait provides defaults.
    fn lease(&self) -> Option<Lease> {
        self.inner.lease()
    }

    fn limit(&self) -> usize {
        self.inner.limit()
    }

    async fn recover_worker(&self, worker_id: &str) -> Result<usize, Error> {
        self.inner.recover_worker(worker_id).await
    }
}

#[macros::harbor]
struct Books;

#[macros::harbor]
impl Books {
    fn name(&self) -> &'static str {
        "books"
    }

    fn start_urls(&self) -> impl Future<Output = Vec<String>> + Send {
        std::future::ready(vec!["https://books.toscrape.com/".to_owned()])
    }

    async fn index(&self, response: Response) -> Result<(), halo::harbor::Error> {
        // Extract the first book. The Store, not Queue, writes the Item.
        let title = {
            let page = response.css()?;
            css::select(&page, "article.product_pod h3 a", &css::Config::default())?
                .first()
                .and_then(|link| link.get("title"))
                .ok_or_else(|| halo::harbor::Error::message("missing book title"))?
                .to_string()
        };
        println!("title={title}");
        let fields = item::Values::from([("title".to_owned(), title.into())]);
        self.tx.item(vec![item::Map::new(fields)]).await
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Inject one scheduler instance for the lifetime of this Worker.
    let queue = Queue {
        inner: Memory::new().with_limit(2)?,
        claimed: AtomicUsize::new(0),
    };
    worker::Engine::new(worker::Config::default())
        .with_scheduler(queue)
        .with_spider(Books::new())
        .run()
        .await?;
    Ok(())
}
```

Run `cargo run --bin scheduler`. Expect `title=...` and one new JSONL record under
`data/items/output/books/`. After the write, press Ctrl-C. A successful single claim
prints `claimed=1` on shutdown. Claiming the same Request again counts as another claim.

## Selectors

List a field's selectors in priority order under `selectors`, even for a single selector.
The field's `kind` controls media processing. Each selector's `kind` determines how to interpret
its `expr`. The first nonempty result wins.

In rules mode, selector expressions determine result cardinality directly: zero matches produce
`null`, one match produces a scalar or element object, and multiple matches produce an array.
There is no separate `select` option. Media fields are declared with
`node.fields.<name>.kind = image | video | audio`; crawler normalizes them into fixed media objects
before validator processes `item.schema`.

Code mode parses HTML through `response.css()?` and uses the native `scrape_core::Soup` and `Tag`
APIs. Healing is a CSS-only, opt-in capability that scans the current HTML document; it does not
persist node fingerprints, apply to JSONPath, or invoke AI. Rules mode enables the same CSS
implementation with:

```yaml
args:
  healing:
    min: 0.8
```

CSS and XPath use the same parsed HTML in a Rules node. On an EastMoney fund profile, use
`td[1]` for the first cell of each row, not `(//td)[1]` for the first cell on the entire page:

```yaml
fields:
  values:
    # Keep a list even for a single row.
    default: []
    selectors:
      - kind: xpath
        expr: "//table[contains(@class,'info')]//tr/td[1]"
  manager_url:
    selectors:
      - kind: xpath
        expr: "//th[normalize-space(.)='基金经理人']/following-sibling::td[1]/a/@href"
```

Elements yield their descendant text. `/text()` selects only direct text nodes and `/@href`
selects existing attributes. To process a table by row, select `tr` elements with CSS, set
`each` on the edge, and query cells in the current row with `from: $item`.
An empty result tries the next selector. `count(...)` and `boolean(...)` return numbers and
booleans; zero and false are valid results. Healing applies only to CSS.

```rust
// Use Harbor's CSS entry point for positional selectors.
let soup = response.css()?;
let cells = halo::harbor::selector::css::select(
    &soup, "table.info tr > td:first-of-type", &Default::default(),
)?;
// Reuse one DOM and one XPath index for multiple expressions.
let xpath = halo::harbor::selector::xpath::Document::new(&soup)?;
let names = xpath.select("//table[contains(@class,'info')]//tr/td[1]")?;
let links = xpath.select("//a/@href")?;
```

The Rules executor deserializes a JSON response once and reuses that document across JSON fields.
Code mode obtains the full `serde_json::Value` through `Response::json<T>()`, then queries it with
RFC 9535 JSONPath. Selected values are returned by reference without stringifying numbers, booleans,
objects, or arrays:

```rust
let document: serde_json::Value = response.json()?;
let stock_codes = halo::harbor::selector::json::select(&document, "$.data.diff[*].f12")?;
```

Rules mode uses the same selector. This EastMoney example requests six securities on one page
(`pn=1&pz=6`) and selects only the code (`f12`) and name (`f14`) of each security:

```yaml
spider:
  name: eastmoney
  start:
    - node: index
      url: "https://push2.eastmoney.com/api/qt/ulist/get?fltt=2&secids=1.601398,1.600036,1.600030,1.601318,0.300059,1.600705&fields=f12,f14&np=1&pn=1&pz=6"

graph:
  nodes:
    index:
      fields:
        quotes:
          selectors: [{kind: json, expr: "$.data.diff"}]
        total:
          selectors: [{kind: json, expr: "$.data.total"}]
  edges:
    - from: index
      kind: item
      # Emit one Item per security, with the total from the page.
      each: $fields.quotes
      vals:
        code: {from: $item.f12}
        name: {from: $item.f14}
        total: {from: $fields.total}

item:
  schema:
    fields:
      code: {type: string}
      name: {type: string}
      total: {type: int}
```

`each` selects the list to iterate. `$item` is the current row. The Item edge above uses the
built-in `item` handler. Set `fn: save` on the edge only if your Spider registers that handler.

The same rule applies to Request edges. This response has two funds and three page-level tags:

```json
{
  "data": {
    "items": [
      {"code": "001", "title": "Fund A", "url": "/fund/001"},
      {"code": "002", "url": "/fund/002"}
    ],
    "tags": ["equity", "bond", "index"]
  }
}
```

```yaml
spider:
  name: fund_list
  start: [{node: index, url: "https://example.org/funds"}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.data.items"}]}
        tags: {selectors: [{kind: json, expr: "$.data.tags"}]}
        title:
          # Read only the current row. Use an empty string for a missing title.
          default: ""
          selectors: [{kind: json, from: $item, expr: "$.title"}]
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      request:
        node: detail
        url: {from: $item.url}
        vals:
          code: {from: $item.code}
          title: {from: $fields.title}
          # Pass all page tags to every request.
          tags: {from: $fields.tags}
```

The edge produces two detail requests. The first has `code: "001"` and `title: "Fund A"`;
the second has `code: "002"` and `title: ""`. Both receive all three tags. Only the list
selected by `each` determines the number of iterations. Other arrays in `request.vals` pass
through intact, regardless of length. Each `request.url` must resolve to a single URL.
A null, empty or whitespace-only URL skips that row.

A valid miss tries the next selector, then the field's `default` or `null`. A miss does not
trigger a parse retry. Invalid JSON and invalid JSONPath expressions are errors.

AI is an independent selector that sends the current Response text and `expr` prompt through an
OpenAI-compatible Chat Completion endpoint. Its result is strictly one JSON object:

Without `from` a selector reads the current Response. CSS, XPath, regex, JSON and AI selectors
can use `from: $fields.name` for another field in this node, or `from: $item` and `from: $item.path`
for the current row. Arrays pass through as a whole. CSS and XPath can query an HTML element.
Without `from`, `kind: json` parses the response body. With `from`, JSONPath queries the
supplied value directly, without decoding strings. For example, `{kind: json, from: $item.code, expr: "$"}`
preserves `"001234"` with its leading zeros. `"false"` stays a string and `false` stays a boolean.
Parse JSON embedded in a string in your application code.
Regex and AI read text; objects and arrays are serialized as JSON.

Fields and binds that depend on `$item`, even indirectly, are computed per row. Other values
are shared across the page. Missing inputs or misses try the next selector before `default`.
Configuration loading rejects missing references and cycles, including those in fallbacks.

The two fields below try CSS first. When both match, the model is never called. Otherwise
they share the successful AI result within one parse because `article` is used only as a selector input.
For per-row sharing, set `from: $item.text` on the AI selector.

```yaml
fields:
  article:
    selectors:
      - kind: ai
        expr: 'Return the title and author as {"title":"...","author":"..."}'
  title:
    selectors:
      - {kind: css, expr: "h1::text"}
      - {kind: json, from: $fields.article, expr: "$.title"}
  author:
    selectors:
      - {kind: css, expr: ".author::text"}
      - {kind: json, from: $fields.article, expr: "$.author"}
```

Provider configuration is Worker-local and is constructed once, then reused by code and Rules
selection through `response.ai(expr).await`:

```rust
use halo::harbor::{ai, engine};

let openai = ai::OpenAI::new(
    "https://api.example.com/v1",
    api_key,
    "model-name",
)?;
let mut engine = engine::Engine::new()
    .with_ai(openai)
    .with_rules(rules)
    .with_spider(Newspaper::new())
    .build();
```

The application obtains `base_url`, `api_key`, and `model_name` from its chosen configuration or
secret source before constructing `ai::OpenAI`; crawler does not read those values from the
environment. Provider settings and credentials never enter Rules or Trace snapshots. `base_url`
must be an absolute HTTP(S) endpoint without embedded credentials, a query, or a fragment. Every
Worker that can claim AI work from the same task pool must use an equivalent provider endpoint and
model. AI does not generate CSS and is not invoked by CSS healing. The request also sets
`response_format=json_object`; arrays, scalars, Markdown, and prose are rejected after the response
is received. The Response body buffer is limited to 1 MiB
before character-set decoding. The complete UTF-8 prompt, including `expr`, the fixed constraint,
and decoded content, is independently limited to 1 MiB. The provider HTTP body is limited to 4 MiB
after HTTP content decoding and before `async-openai` buffers it. Each provider attempt has a
60-second timeout. Rules AI selectors use `error_selector`. A full `error_parse` retry
does not reuse AI results from the previous parse.

## Rules Mode

**Preview one node**

Use `preview(request)` to fetch and parse one node without following its links. For an existing
`Response`, use `rules.preview_response(response).await?` without opening the Downloader.
Pass `Request::new(url)?.with_node("detail")` for a specific URL or use `initial_requests` to
apply the DSL start settings. This example assumes a list node with a request edge to `detail`.

```rust
use halo::harbor::{config::Config, engine::Engine};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Keep the mode, headers and other options from the first eligible start.
    let config = Config::load("rules.yaml").await?;
    let start = config.initial_requests("demo", config.next_trace_id(), Default::default())?
        .into_iter().next().ok_or("no start URL")?;
    let mut rules = Engine::new().with_rules(config);
    let list = rules.preview(start).await?;
    println!("requests={} errors={}", list.requests.len(), list.errors.len());

    // Inspect each attempt without printing expressions that may contain sensitive data.
    for (field, attempts) in &list.matches {
        for m in attempts {
            println!("{field}[{}] {} {} count={} each={:?} row={:?}",
                m.index, m.selector, m.kind, m.count, m.each.as_deref(), m.row);
            if let (Some(score), Some(min)) = (m.score, m.min) {
                println!("  score={score:.3} min={min:.3}");
            }
        }
    }

    // Follow just one detail request, preserving its vals.
    if let Some(request) = list.requests.into_iter().find(|r| r.node_key() == "detail") {
        let detail = rules.preview(request).await?;
        println!("items={} errors={}", detail.items.len(), detail.errors.len());
        for error in &detail.errors {
            println!("{} {:?} {:?}", error.stage, error.field, error.depends);
        }
    }
    Ok(())
}
```

- `fields` and `binds` contain successful results. Selector misses use normal field defaults.
  For execution errors, inspect `stage`, `field`, `index`, `depends` and `message` in `errors`.
  Failed dependencies omit only the affected Item keys. Ordinary empty values still go through
  `item.schema` validation.
- `matches` lists only selectors that ran, in order by field. `selector` identifies the type
  (`css`, `xpath`, `json`, `regex` or `ai`), and `kind` describes the match result.
  `index` is zero-based and `expr` is the configured expression. Extraction stops at the first
  direct (`exact`) or CSS Healing (`healing`) hit. A `miss` returned no usable value; defaults
  do not count. For `error`, look up the field and selector index in `errors`.
- In `matches` and `errors`, `each` identifies the row source (such as `$fields.rows`) and `row`
  is its original one-based position, even after earlier rows were skipped. Page-level results
  omit both. An unresolved source has `each` but no `row`. The selector, edge or output `index`
  remains zero-based.
- `count` excludes empty row placeholders. For example, `$.rows` matches a nonempty array once,
  while `$.rows[*].code` counts two hits if only two of three rows have codes. Only CSS Healing
  reports the best `score` and threshold `min`. A score below the threshold remains visible
  even if a later selector supplies the value.
- `edges` lists this node's branches in graph order. `matched` is `Some(true)`, `Some(false)` or
  `None` for an undecidable condition. Inspect `requests` and `items` for candidates, including
  invalid rows. Invalid configuration or input returns `Err`. Check `errors` for execution issues;
  `response` is `None` if no response was obtained.
- Preview does not start a Worker, enqueue requests, write dedup fingerprints, retry stages,
  download attachments, invoke Spider Item functions or submit to the Store. Custom middleware
  is excluded unless `Middleware::preview` returns `true` for that hook and instance.
  `order` and `skip` still apply. Live fetching, AI selectors and opted-in code can access
  external services. Avoid logging complete requests or responses containing credentials.

Use `each: $fields.rows` on an Item edge to skip empty results, process a single match once,
or iterate an array. For CSS elements, read the current row text with `$item.text`. A single
match does not require `default: []`.

In an Item edge's `vals` with `each`, use `$item.published_by.login` for a nested field,
`$item.authors[0].name` for the first author's name, or `$item['a.b']` for a literal key
containing a dot. Each path can select at most one value. Use wildcards, slices, unions,
filters and descendant searches in the upstream JSON selector, not in `$item` mappings.
Missing fields, out-of-range indices and `null` omit the mapped field. Values such as `0`,
`false` and `""` are preserved.

Rules loads task seeds, a request graph, extraction, bindings, and Item Schema from YAML, while the
runtime still loads a Rust Spider. Multiple Rules configurations can share the same Spider business
code and concrete Item type; a Rules `spider.name` becomes the local `task_id` and does not have to
equal the deployed Rust `Spider::name()`.

```rust
let rules = config::Config::load("examples/rules-newspaper.yaml").await?;
let mut engine = engine::Engine::new()
    .with_rules(rules)
    .with_spider(Newspaper::new())
    .build();
```

Both start and child Requests run their configured `before_scheduler` hooks before enqueueing.
To deduplicate start URLs, set `dedup` on the relevant `start` entries. It is not enabled implicitly.

`spider.start[*]` and request edges use one complete Request Spec. Requests have their node, URL,
transport, priority, and vals before entering Tx or Scheduler. Put `each` on either a Request
or Item edge. Its `when` is evaluated per row. Edges with the same `each` share row fields and
binds. Without `each` the edge runs once per page and cannot use row values. Each iteration
accepts one URL or null. Arrays in `request.vals` are passed through intact, never zipped.

Each edge resolves only the dependencies needed by its `when` before building its output.
`all` stops at the first false condition, and `any` stops at the first true one.
In the example below, Fund B has `enabled: false`, so the detail URL and any AI selectors
used only for that request are skipped. Its list Item and the page-level pagination edge
are unaffected. Edges sharing a row reuse values already computed on that row.
A selector error in a condition uses `error_selector` and does not make the condition false.

For an input of `{"rows":[{"code":"001","title":"Fund A","price":123.45,"enabled":true},{"code":"002","price":0.0,"enabled":false},{"code":"003","name":"Fund C","price":3.0,"enabled":true}],"next":"/page2"}`,
the following rules produce three Items, including `"title":""` in row two, detail requests for rows
one and three, and a single next-page request.

```yaml
spider:
  name: funds
  start: [{node: index, url: "https://example.org/funds"}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        code: {selectors: [{kind: json, from: $item, expr: "$.code"}]}
        title:
          default: ""
          selectors:
            - {kind: json, from: $item, expr: "$.title"}
            - {kind: json, from: $item, expr: "$.name"}
        price: {selectors: [{kind: json, from: $item, expr: "$.price"}]}
        enabled: {selectors: [{kind: json, from: $item, expr: "$.enabled"}]}
        next: {selectors: [{kind: json, expr: "$.next"}]}
      binds:
        link:
          kind: template
          template: "/detail/{id}"
          vars: {id: {from: $fields.code}}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $fields.enabled, op: eq, value: true}
      request:
        node: detail
        url: {from: $binds.link}
        vals: {code: {from: $fields.code}, title: {from: $fields.title}}
    - from: index
      kind: item
      each: $fields.rows
    - from: index
      kind: request
      when: {from: $fields.next, op: present}
      request: {node: index, url: {from: $fields.next}}
item:
  schema:
    fields:
      code: {type: string}
      title: {type: string}
      price: {type: float}
      enabled: {type: boolean}
```

Within a node, `binds` follow their dependencies regardless of declaration order. For example,
`page_url` can reference `$binds.page` even if `page` is declared later. Pipeline transforms
still run in list order. Missing references and cycles are rejected when loading the rules.

Each `binds` template renders a single value. Array and object variables are rejected.
Set `each: $fields.rows` on the Request or Item edge and read the current row with `$item.code`.
When the template supplies `request.url`, a null, empty or whitespace-only variable skips that row.
With `/detail/{code}.html` and `[{"code":"001"},{"code":""},{"code":"003"}]`, only
`/detail/001.html` and `/detail/003.html` are requested, at `vals.idx` 1 and 3. Other values stay
aligned with their original rows. Both `0` and `false` are valid. Ordinary text templates still
render rows with empty strings.

Each child inherits `Response.vals` before applying `edge.request.vals`. If `before_parse`
changes `page` from 1 to 2, `$vals.page` in `when`, `binds` and Item mappings reads 2.
Setting `vals: {page: 3}` on one child makes its request template `{vals.page}` read 3
without changing the current node or sibling edges.

Each child of an `each` edge gets a one-based `vals.idx` before rendering. Skipping a row
does not renumber later rows. A single row gets index 1. For a list of links use
`each: $binds.post_urls` with `url: {from: $item}`. Pagination without `each` adds no new index.

Qualify business variables in request headers, cookies and bodies. Use `{vals.code}` on a start
request. Child requests may also read the current field or binding with `{fields.code}`
or `{binds.code}`. Only `{idx}` and `{topic}` can omit the prefix; both read the current Request's
`vals`. A `binds.template` uses its own local variables declared in `vars`.

For a POST per row, replace the detail edge in the example above with:

```yaml
- from: index
  kind: request
  each: $fields.rows
  request:
    node: detail
    url: {from: $binds.link}
    method: POST
    vals: {code: {from: $fields.code}}
    headers: {X-Code: "{vals.code}"}
    body:
      kind: json
      data: {code: "{vals.code}"}
```

For HTML lists, select whole rows such as `tr`, then use CSS or XPath with `from: $item`
to select cells within each row. See [daily funds](../examples/rules-eastmoney-funds-daily.yaml),
[historical NAV](../examples/rules-eastmoney-funds-history.yaml) and [X accounts](../examples/rules-x-profile.yaml).

The daily funds example leaves deduplication off for overview, holdings and industry details
so the same URLs can be collected each day. To deduplicate reruns on the same business day,
set `message.snapshot.params["business_date"]` to the dispatcher's business date (`YYYY-MM-DD`),
not the fund's NAV date. Child requests inherit this value. Under `request` on each of the
three edges, set:

```yaml
middlewares:
  - name: dedup
    hook: before_scheduler
    args: {key: ["$vals.business_date", "$request.url"], ttl: -1}
```

When building follow-up requests, blank links and non-HTTP(S) links such as `mailto:`, `tel:`,
`javascript:` and `data:` skip only their own rows. Extracted fields and same-page Items are
unchanged. For example, `[{"url":"/detail/1"},{"url":"mailto:editor@example.com"},{"url":"/detail/3"}]`
used with `$item.url` produces two
requests with `idx` and `vals` from rows 1 and 3. Relative links resolve against the final page URL.

Set `allow_url_pattern` next to `url` on a `spider.start[*]` entry or a `graph.edges[*].request`.
For example, follow only numbered detail pages and selected article links:

```yaml
- from: index
  kind: request
  each: $fields.links
  request:
    node: detail
    url: {from: $item}
    allow_url_pattern:
      - '^https://example\.com/detail/\d+\.html$'
      - '^https://example\.com/article/\d+\?view=full#content$'
```

Omit the list or use `[]` to allow all URLs. Patterns apply only to the current start entry or
edge. Before deduplication, Harbor checks the resolved URL including its query and fragment.
Any match allows the link. Unmatched links are neither queued nor retried, and the remaining
rows keep their original indices and values. Empty, whitespace-only or invalid patterns fail
when loading the configuration. The error identifies the list index.
Each rejected start or child URL adds one to both `total` and `filter` on its target node.
The Trace retains those counters even if every start URL is filtered. Enqueuing an allowed URL
does not increment `total` in advance.
For example, `/detail/42.html?page=1` does not match the first pattern. To allow any query or
fragment, change `\.html$` to `\.html(?:[?#].*)?$`. Single-quoted YAML preserves backslashes.

For both a single Item and `each`, an explicit Item edge `vals` mapping uses only its specified
source. For example, `title: {from: $item.title}` keeps an empty title even if the page has a title.
`""`, `0` and `[]` are preserved. A null or missing source omits the field. Only unmapped fields
use the same name in `binds`, then `fields`. Use `required` in `item.schema` to reject missing values.
Rules constructs the Spider's Rust Item via the derived `Item::from_values`, assigns its SchemaKey,
and calls the built-in `item` function or the edge's `fn`.

Define required fields, lengths, and formats in `item.schema.fields.<field>.rules`.
Configure Item middleware on the node's `middlewares`. To enable Item deduplication, specify
`hook: before_item` and use `$item.field` paths. Configure `rate_limit` and `$request.url`
deduplication on Requests only.

The built-in `before_item.validate` runs the schema by default and takes no rule arguments.
To skip it, add `{name: validate, hook: before_item, skip: true}` to the node's `middlewares`.
Rust Items without a schema pass through. Use custom `before_item` middleware for business
checks. To run an edge only when a field has a value, use `present` in its `when` condition.

Tasks and traces in one Engine automatically share validators for identical `item.schema` values.
The Engine caches the 256 most recently used schemas. Items already built keep their validator
even after eviction. The Engine prepares an evicted schema again the next time it is needed.

With `each`, a missing required title filters just that row and increments `items.validate`.
Other rows can still be submitted, whether you use `item::Map` or a typed Rust Item.
Match the Rust fields and types to `item.schema`: if the schema accepts a row but Rust cannot
construct the Item, the Request reports the construction error. Skipping all `before_item.validate`
instances does not bypass Rust type checks.
Request and bind templates parse their source once; braces introduced by a resolved value remain data
and are never interpreted as another template expression.

Set `spider.topic` alongside `spider.name`. The first configured Store topic wins:

- Rules (`.with_rules(...)` or `.with_load(...)`): DSL `spider.topic`, then Engine `.with_topic(...)`, then DSL `spider.name`.
- A new Code trace: Engine `.with_topic(...)`, then the Rust Spider's `name()`.

Harbor writes the effective value to the initial Request's `vals.topic`, carries it through
descendant Requests, and exposes it as the routing value `Payload.vals["topic"]` to the Item Store. Other
Request `vals` are not copied into the Payload. `start` and Request edges cannot override this reserved value.
Custom downloaders and middleware must not add, remove or replace `vals.topic`.
For every Rules Request, the shared Executor directly interprets the DSL node selected by `Request.node`;
it does not call the Rust Spider's Code-mode `index` entry. The same Executor path handles both modes,
with the Trace Snapshot deciding whether the Request is Code or Rules.
Every concrete Item derives `serde::Serialize`, `serde::Deserialize`, and `macros::Item`, rejects unknown
serde fields, and explicitly owns one `#[serde(skip)] item::State`. The Item derive generates
`from_values / state / state_mut`; business code does not write those adapter methods. Additional Item
functions referenced by edge `fn` are marked with `#[item]`; local Rules assembly panics before runtime
initialization when a referenced function is not registered.
The complete executable example is in [examples/src/bin/rules.rs](../examples/src/bin/rules.rs).

## Item Storage

Engine uses `item::Jsonl` as its default Item Store. It writes one record per line below
`./data/items/output/<task_id>/<yyyy-mm-dd-HH>.jsonl`, using the stable shape
`{"id":"...","data":{...}}`. `self.tx.request(...)` submits Requests to the Scheduler, while
`self.tx.item(...)` submits an Item-only `Payload` through `Store::submit(&Payload)`. The two
dependencies are independent: `.with_scheduler(...)` replaces Request scheduling and
`.with_store(...)` selects the single Item Store for this Engine run and replaces Item persistence. The
selection is fixed when `build()` completes; the framework does not route a later Item to another Store
or fan one submission out to multiple Stores. There is no `persister_id` field to configure.

`Jsonl::with_dir(path)` changes the output root. It serializes a complete Payload before taking the
hourly file's append lock, then writes and flushes the complete byte sequence. A write or flush error
is logged and returned without a transaction or file rollback; bytes already written may remain. Its
open-file cache is bounded; additional busy paths use uncached handles rather than growing the cache.
Jsonl owns submission-failure snapshots below
`<dir>/data/items/snapshots/`; it publishes each snapshot through a flushed temporary file and atomic
rename, removes it after a later successful retry of the same immutable Payload projection, and leaves an exhausted
snapshot for manual handling. Equal immutable Payload projections may share this recovery snapshot,
but every `submit` call still reaches output and no durable replay index or Item deduplication is created.
Item submission is at-least-once. Business Item deduplication is downstream business logic outside
the Store contract.
Every Store implementation validates the complete Payload with `Payload::validate_store()` before
backend mutation. After Store retries are exhausted, `error_item` is a best-effort notification for
each Item: callback failures are logged, while the original Store error remains the Request failure.

To write Items to a Redis queue, replace the Store:

```rust
use halo_harbor_contrib::store::redis::Redis;
use halo::harbor::engine;

let store = Redis::new("redis://127.0.0.1:6379")?.with_namespace("output")?;

let engine = engine::Engine::new()
    .with_spider(ExampleSpider::new())
    .with_store(store)
    .build();
```

When sharing a Redis database, use separate namespaces for the Store (`output` by default)
and Scheduler (`crawler` by default), and a distinct Load queue. For example, topic `traces`
writes to `output:traces`, separate from `crawler:traces` and `harbor:task-config`.

The Redis Store appends one JSON message per Item to the Redis list key
`<namespace>:<Payload.vals["topic"]>`. It only produces queue messages; a downstream consumer reads them
with `BLPOP` for FIFO order because the producer uses `RPUSH`. Request scheduling stays with the Scheduler.

## Request Execution

To customize request middleware, implement only the hooks you need. The optional `order`
method stays synchronous. This example sets the preferred language before download:

```rust
use halo::harbor::{Request, async_trait};
use halo::harbor::middleware::{Error, Middleware, Next, Spec};

struct Language;

#[async_trait]
impl Middleware for Language {
    async fn before_download(
        &self,
        request: Request,
        _spec: &Spec,
    ) -> Result<Next<Request>, Error> {
        // Only requests that select this hook get the header.
        let request = request.with_header("Accept-Language", "zh-CN")
            .map_err(|err| Error::Message(err.to_string()))?;
        Ok(Next::Continue(request))
    }
}

// Register the implementation before starting the Worker.
let engine = worker::Engine::new(worker::Config::default())
    .with_middleware("language", Language);
```

Register custom implementations on the Worker that runs the rules. Both static rules and
rules from `Load` check active middleware before creating a Trace. Skipped instances need
no registration. Use the same name and hook on each request that needs the header:

```yaml
spider:
  name: books
  start:
    - node: index
      url: "https://example.com/books"
      middlewares:
        - hook: before_download
          name: language
graph:
  nodes:
    index: {}
  edges: []
```

`Next::Continue(request)` passes the request on. `Next::Skip` skips the current request.

Use `.with_spider_middleware(spec)` for lifecycle callbacks. Set `hook` to `before_spider`
or `after_spider`, or omit it to run both. Other hook names fail at startup.
In code, use `Spec::new("dedup").skip()` to skip that middleware instance; without `skip()` it is enabled.

`Scheduler::push` treats the same Request ID and initial Snapshot as an idempotent replay, atomically
adds missing Requests, and rejects the whole collection when any existing Snapshot conflicts.
For a directly awaited `Tx.request` call inside a Request execution, framework-created child IDs are
derived from the parent Request ID, the canonical initial child specification, and that specification's
occurrence within the current parse attempt. Replaying the same output after a parse retry or requeue
therefore reuses its ID, while intentional identical children in one attempt remain distinct. An ID set
with `Request::with_id` remains authoritative. This is Request-output replay protection, not business
Dedup; Items and detached Tx output retain their at-least-once semantics.

Within one execution of a parent Request, `error_parse` retries skip identical children already
queued successfully. These children do not enter `before_scheduler` again. Children that were not
queued may be retried. Repeated skips count once toward `total` and only the final reason
(`filter`, `validate`, or `dedup`) counts. A successful push supersedes any previous skips.
For example, if two identical links yield one successful detail request and one duplicate,
replaying the same pair still gives `total=2, done=1, dedup=1`. Duplicate URLs in
one attempt or on different pages follow the configured dedup rules. Claiming the parent again starts
with an empty submission record. Reusing an explicit ID with changed content still goes through
the Scheduler's conflict check.

During a parse retry within the same parent execution, only Item IDs successfully written by
`Store::submit` are skipped. An Item filtered out of a mixed batch can be corrected and submitted
again under the same ID, even when other Items in that batch were stored.

The current Request is acknowledged before execution, has its lease refreshed through
`Scheduler::refresh_lease` while it is running and while completion is being submitted, and then
completed through `Scheduler::success` or `Scheduler::failure`. Each Scheduler owns its lease timeout
and refresh interval; Memory defaults to a 30-second timeout and a 10-second interval. Definitive
ownership loss before the final Payload exists stops execution without settlement. Once that Payload
exists, `success / failure` is authoritative: a concurrent refresh error cannot cancel settlement,
and transient settlement errors retry the same Payload without re-executing the Request.
For every Request returned by one logical `next_requests` claim, Engine derives its initial local lease
deadline from a monotonic instant recorded before the first attempt and retained across transient
retries, so Scheduler, network, and retry latency consume part of the conservative lease budget. It
never compares a Worker's wall clock with Scheduler server time; a successful refresh starts the next
local deadline from its own monotonic start.
Failures after acknowledgment preserve ordered, duplicate-free failed Worker history; claim expiry
before acknowledgment does not consume an attempt. Memory reads Trace Snapshots only from its
immutable in-process map.
Engine tracks cloned Tx producers directly, so delayed output is drained without a fixed idle timeout.
Its internal coordinator is one Kameo Actor; Request and output I/O remains in independent Tokio tasks.
An empty claim waits one second and retries by default; `with_idle_interval(duration)` replaces this
positive startup-frozen interval. Empty queues never stop the Worker. `Runtime::start()` listens for
SIGINT/SIGTERM, stops new claims, lets an active claim return, drains accepted Request and Tx work
without an internal timeout, and then closes its components.
An awaited Tx call can use the current Request context. A Tx cloned during parsing and moved into a
detached task retains `task_id`, `trace_id` and the current business values. It never retains Request
ownership, lease identity, node, version, or stats.
Every emitted Request must match that Tx `task_id / trace_id` before any `before_scheduler` Middleware
runs. Middleware can update business values but must preserve `id`, `task_id`, `trace_id`,
and `node`. It cannot add, remove, or replace `vals.topic`.
Set Request concurrency and Event capacity on the Runtime using `with_concurrency` and
`with_event_limit` before startup. The Scheduler supplies the current limit for each claim.
Event capacity is released when the Actor starts handling an Event, while the Tx call continues waiting
for the corresponding Scheduler and Middleware work to finish.

## Deduplication

Within a task and node, Request and Item rules are separate. The same rule deduplicates across
Traces. To apply several `dedup` rules on one hook, give each a distinct instance `key` and list
its ordered field paths in `args.key`. Changing the instance key, paths, or path order isolates
the rule. A title of `A` does not suppress a code of `A` under a separate rule.
Object keys are sorted recursively; array order, JSON types, and duplicate values remain significant.

When deduplication is configured, `before_scheduler` checks existing fingerprints. Within a batch
only the first Request with that fingerprint to pass all middleware is queued. Fingerprints are
written after `Scheduler::init` succeeds for initial Rules Requests or `Scheduler::push` succeeds
for `Tx::request`. A skipped Request or failed enqueue leaves no fingerprint. A fingerprint write
failure is logged without resubmitting accepted Requests. Concurrent Workers can both admit the
same fingerprint before either write completes.

For a Rules `each` edge, the built-in `item` handler submits the page's accepted rows in order in
one Store call. An empty batch is skipped. Custom `Spider::item` and named handlers such as
`fn: save` still run once per row and control their own submissions.

For Items, `before_item` checks membership and only the first matching Item to pass all middleware
in a batch proceeds. Fingerprints are written only after `Store::submit` succeeds. A skipped Item or
failed submission leaves no fingerprint. Concurrent batches can both pass the check. A fingerprint
write failure is logged and does not resubmit stored Items.
Declare every node-level Item dedup key in `item.schema.fields`. A row missing a key does not
produce a fingerprint and proceeds to schema validation without affecting the other rows.

`middleware::dedup::Memory` uses exact membership. Omitted TTL or `-1` lasts for the process
lifetime, `0` bypasses lookup and storage, and a positive integer expires after that many
milliseconds from insertion. Use `.with_dedup(["$request.url"], None)` for a permanent rule
without an instance key.

For `$request.url` deduplication, normalization affects only the fingerprint, not the Request URL.
HTTP ignores the fragment; Browser keeps it. For example, `/fundranking.html#ddesc` and
`/fundranking.html#dasc` count as one URL in HTTP mode and two in Browser mode.
Set `args.normalize.enabled: false` to use the original URL in either mode.

`halo_harbor_contrib::middleware::dedup::Redis` uses RedisBloom with explicit `capacity / error_rate` options,
accepts Bloom false positives, has no configurable namespace, and rejects positive finite TTL rather
than emulating member expiry with Sets or rotating buckets. The first Worker that creates a
`task_id + node` filter fixes its actual options; every Worker sharing that bucket must use equivalent
options.

## HTTP Downloader

Set `User-Agent` in `headers` to identify your client. If omitted, each download uses a
Harbor UA with a version and a random suffix. It is not stored in the snapshot. Same-origin
redirects keep the current UA. Cross-origin redirects use a generated UA instead of forwarding
your custom value. Only Browser requests accept `wait_selector`, `scroll` and `block_resources`.

The HTTP downloader applies proxy and TLS settings per Request. It reuses clients only for the same
proxy URL and `accept_invalid_certs` setting, retains at most 64 idle clients by default, lazily
expires them after 90 idle seconds, and clears the pool on `Http::close()`. The oldest idle client is
evicted under pressure; active clients are never evicted and may temporarily exceed the idle bound.
`Http::with_max_idle_clients` replaces this startup-time Worker setting.
Direct requests, distinct proxy credentials, and different TLS behavior never share a client entry.

One Worker accepts at most 64 MiB of decoded response body by default. `Http::with_max_body_bytes`
can replace that ceiling, while code or Rules `Request.max_body_bytes` may only select a positive limit
less than or equal to it; a value above the Worker ceiling fails before network I/O. Bodies are consumed as
decoded chunks without preallocating the limit, but the successful result remains one bounded
`Response.body: Bytes`; this contract does not expose a public stream or file sink. `Request.timeout`
is one budget for connection, every redirect, and the final body. A redirect never resets it, while
each new download retry receives a fresh full budget.
Only `301`, `302`, `303`, `307`, and `308` are followed. When a redirect changes a body-bearing Request
to GET, body-related headers are removed together with the discarded body; an original GET body keeps
its headers.

### Headers

`Headers` wraps the standard `http::HeaderMap`, preserving case-insensitive names, raw response
values, and repeated fields. `set` replaces a name and `append` adds another value; Rules input stays
single-valued. Request Snapshots normalize names and serialize every name to a value array, while
non-string Request values are rejected at the Snapshot boundary.

### Cookies

Each Request carries a serializable CookieStore snapshot. Every response cookie is applied with
standard Domain, Path, Secure, Max-Age, and Expires rules before parsing, and descendant Requests
carry the resulting lineage through Scheduler recovery. Parallel siblings keep independent snapshots.
On a cross-origin follow or redirect, source headers are removed and the store is reduced to cookies
applicable to the target URL, so unrelated credentials cannot enter the target Request Snapshot.
Cross-site public-suffix Domain attributes are rejected; an identical public-suffix Request host is
normalized to HostOnly. A raw `Cookie` header is never a second session source, so code and Rules
must use the Request cookie API.

## Rate Limiting

`rate_limit` uses fixed QPS unless `adaptive: true` is set. Use the same settings for each active
group. The group defaults to the request URL host. The built-in Memory implementation is local
to the Worker. For shared limits, register the same Redis server on each Worker:

```rust
use halo_harbor_contrib::middleware::rate_limit::Redis;

// A group shares one schedule across tasks and Workers, using Redis server time.
let engine = engine.with_middleware("rate_limit", Redis::new("redis://127.0.0.1:6379")?);
```

```yaml
middlewares:
  - hook: before_download
    name: rate_limit
    args:
      group: example_api
      qps: 10
      adaptive: true
      min_qps: 2
```

`min_qps` requires adaptive mode, defaults to 10% of `qps` and must be positive and no higher than `qps`.

- The first 429 per round halves the rate: `10 → 5 → 2.5 → 2`. At the floor a new 429 still
  advances the round and resets the recovery window. Other 429s from that round do not halve it again.
- A valid `Retry-After` on 429 or 503 pauses the whole group until the latest deadline.
  A 503 never lowers QPS. Other errors and timeouts do not lower QPS either.
  Requests already sent finish normally. Waiting requests recheck before proceeding.
- After a rate change or the end of a pause, at least 10 seconds and three successful HTTP
  2xx/3xx responses from newly admitted requests are required to add 10% of the configured
  maximum (1 here). Each increase resets the window; the rate cannot exceed `qps`. Idle time
  alone does not raise the rate. Evicted idle groups start fresh.
- `retry` controls individual attempts. Each retry acquires a new slot; waiting does not consume retries.

## Response Text

The v3 response-text contract keeps `Response.body` as the Downloader-delivered bytes after HTTP
content decoding and before character transcoding, and centralizes character decoding in
`Response::text()`. Encoding precedence is BOM, a valid `Content-Type` charset, an HTML
meta declaration within the first 1024 bytes for HTML or a missing MIME type, then UTF-8. Malformed
sequences use Unicode replacement semantics; the runtime performs no statistical charset guessing.
`Response::json<T>()` uses the same decoded text path.

## Runtime Tracing

Enable `worker/runtime-tracing` for Worker or `halo/runtime-tracing` for a standalone Engine.
Keep the Scheduler and Load from the Worker example. Configure tracing in Rust, not in the task YAML.

```toml
[dependencies]
halo = { package = "halo-harbor", version = "=0.4.14" }
worker = { package = "halo-harbor-worker", version = "=0.5.14", features = ["runtime-tracing"] }
```

```rust
use halo::harbor::trace::Tracing;

// Sample approximately 10% of new task runs, or use Tracing::all().
let tracing = Tracing::sample(0.1)?
    .with_endpoint("http://127.0.0.1:4317") // OTLP/gRPC
    .with_service_name("harbor-worker")
    .with_sensitive_fields(["session_ticket", "app_secret"]);

Engine::new(Config { concurrency: 8, ..Config::default() })
    .with_scheduler(scheduler)
    .with_load(load)
    .with_tracing(tracing)
    .run()
    .await?;
```

For OTLP/HTTP, supply the full endpoint such as `http://127.0.0.1:4318/v1/traces`. The first
endpoint and service name are process-wide. Omit the endpoint if the application already installs
its own Reporter. For a standalone Engine, call `.with_tracing(tracing)` after `.build()`.

### View Traces Locally

For console output instead of OTLP, add `fastrace = { version = "0.7.18", default-features = false, features = ["enable"] }`
to your executable's dependencies and omit `with_endpoint`.

`ConsoleReporter` writes complete `SpanRecord` values to the process standard error stream (`stderr`),
so they are visible when the program runs in a local terminal:

```rust
use fastrace::collector::{Config, ConsoleReporter};
use halo::harbor::{engine, trace};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The Reporter is process-wide and must be installed before Engine creates spans.
    fastrace::set_reporter(ConsoleReporter, Config::default());

    let mut engine = engine::Engine::new()
        .with_spider(BasicSpider::new())
        .build()
        .with_tracing(trace::Tracing::all());

    // Preserve the result so completed spans are flushed even when Engine fails.
    let result = engine.start().await;
    fastrace::flush();
    result?;
    Ok(())
}
```

`Config::default()` has a maximum background report interval of one second. A long-running Worker
reports periodically, but the executable should still call `fastrace::flush()` before a normal exit
to deliver remaining records immediately. Configure a different interval explicitly when needed:

```rust
use std::time::Duration;

fastrace::set_reporter(
    ConsoleReporter,
    Config::default().report_interval(Duration::from_millis(500)),
);
```

Console output can also be redirected to a file. Because ConsoleReporter uses `stderr`, regular error
logs enter the same file:

```bash
cargo run --bin <your-bin> 2> runtime-traces.log
```

The fastrace ConsoleReporter is independent of the application log subscriber and `RUST_LOG`.

### Sampling and Trace Structure

Omit `with_tracing` to disable recording on this Worker. `Tracing::sample(ratio)` accepts a finite
number in `0.0..=1.0`. The initializing Worker samples by business `trace_id`. A ratio of zero
starts no new traces, but still honors previously sampled Requests. Enable tracing on all Workers
to see every execution. A retry or a different Worker does not change the decision.

Find a run by `crawler.trace_id` or `crawler.task_id`. The `crawler.init` root ends after initialization
and initial output. Child Requests retain the parent span ID, including on requeue or offline recovery.
Read observed duration as the latest span end minus the earliest start, not the duration of the root.
This is not a completion signal. Each claim has a separate `crawler.request` span:

| Property | Meaning |
| --- | --- |
| `crawler.task_id` | Task identity |
| `crawler.trace_id` | crawler business-run identity |
| `crawler.request_id` | current Request identity |
| `crawler.node` | current node |
| `crawler.version` | Request execution version |
| `crawler.worker_id` | current Worker identity |
| `crawler.mode` | `http` or `browser` |

Depending on the executed path, each Request can contain these spans:

| Span | Scope |
| --- | --- |
| `scheduler.ack` | Confirm execution ownership before Downloader starts |
| `crawler.execute` | Main Middleware, download, and parse lifecycle |
| `middleware.before_download`, `middleware.after_download`, `middleware.before_parse` | Corresponding Middleware stage |
| `downloader.fetch` | One download attempt |
| `executor.parse` | One complete parse attempt |
| `middleware.error_download`, `middleware.error_selector`, `middleware.error_parse` | Terminal download, selector or parse error callback |
| `output.requests`, `output.items` | Request or Item output emitted through Spider Tx |
| `middleware.before_scheduler`, `scheduler.push` | Admission and enqueue of new Requests |
| `middleware.before_item`, `item_store.submit` | Item admission and persistence |
| `middleware.error_item` | Terminal Item submission error callback |
| `scheduler.refresh_lease` | Execution-lease refresh for long work |
| `scheduler.success / failure / release` | Success, failure, or unstarted-release settlement |

Stages that do not run produce no placeholder span. For example, a path without retries has only one
download or parse span, and a path without Item output has no `output.items`. The Request root begins
after Scheduler has claimed the Request; it does not cover idle Engine polling or `next_requests`.

Each operation span uses `span.status_code=ok|error`; failures record only a bounded `error.type`
classification. Retry spans record one-based `retry.attempt`, Tx output records `output.count`, and a
download records `http.request.method` plus `http.response.status_code` after a successful response.
The Reporter record also contains TraceId, SpanId, parent relationship, start time, and duration.

### Context and Data Boundaries

Only the optional `parent_span_id` travels with the Request Snapshot. It does not affect business
identity or deduplication. No tracing header is sent to the target. In `executor.parse` inspect
`fields`, `binds` and `when` events; follow `scheduler.push` to child Requests and
`item_store.submit` to see the submitted values and outcome.

Each HTTP response or rendered Browser DOM has one `downloader.fetch` span with `response.index`.
Parse retries reuse that response. Above 1 MiB of original bytes, the preview is limited to the first
2 KiB after redaction. Check `response.body_bytes`, `response.truncated` or `response.omitted`.
Passwords and short secrets are masked; cookies retain names and long tokens and API keys show
only four characters on each end. Register sensitive business keys with `with_sensitive_fields`.
Unsafe bodies are omitted. Avoid secrets in identifiers, URL paths and arbitrary text.
Restrict collector access and set retention and batch limits on the receiving service.
Collector errors do not trigger crawler retries.

## Development

```bash
cargo fmt --all -- --check
cargo test --workspace --all-targets
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo doc --workspace --all-features --no-deps
```

Each Scheduler owns its Worker identity and supported capture modes; Engine supplies only frozen
concurrency to `open(concurrency)` and a batch size to `next_requests(limit)`. Capability filtering
must remain atomic with claim. Redis and MySQL are the available
persistent Scheduler implementations and are covered by the shared Scheduler conformance suite.
Optional `fastrace` runtime tracing is implemented; the Browser Downloader now uses `thirtyfour` for
Chrome/Chromium navigation and rendered DOM, and mixed HTTP/browser end-to-end acceptance is implemented. If a
Browser Request does not specify `User-Agent`, the Worker derives one from the current Chrome UA for each
navigation; an explicit Request `User-Agent` is preserved. UA selection is request-local and does not change the
Session key or Snapshot. AI provider configuration is already Worker-local: one reusable
`ai::OpenAI` provider is injected through `Engine::with_ai`, while Rules retain only the prompt.

Browser navigation supports only GET without a request `body`. Use HTTP for other methods or request bodies.

Browser login belongs to `spider.login`; it is not a separate login Request. When a Trace is created, the login
configuration is frozen with the Rules DSL at `traces.snapshot.dsl.spider.login`. During Request execution the
Worker reads it from the current Trace Snapshot and does not reread the `spiders` table. Example:

```yaml
spider:
  name: jd_article
  login:
    login_key: jd_main
    url: https://passport.jd.com/
    check:
      selector: ".user-name"
    actions:
      - kind: fill
        selector: "#loginname"
        value: "$vals.username"
      - kind: fill
        selector: "#nloginpwd"
        value: "$vals.password"
      - kind: click
        selector: "#loginsubmit"
      - kind: manual
        timeout: 120000
```

运行本次 Request 前，调用方需要把 `username`、`password` 等敏感值写入 Request `vals`；登录 DSL
只保存 `$vals.<name>` 引用，不保存凭据本身。

All non-empty `selector`, `url`, and `cookie` checks must pass. Login `value` accepts a non-sensitive literal
or a `$vals.<name>` reference. The referenced string comes from the current Request `vals`; credentials do not
come from Worker environment variables.
Cookies are reused in Worker memory by `login_key + origin`; inject
`halo_harbor_contrib::browser::RedisCookieStore` explicitly when Workers must share them. `ttl` and `refresh_after` are milliseconds.
Login failures use the existing `error_download.retry`. Browser is headless by default; manual QR or challenge
flows require a visible remote WebDriver or `Browser::with_headless(false)`.

```rust
use halo::harbor::downloader::browser::Browser;
use halo::harbor::net::Mode;
use halo_harbor_contrib::browser::RedisCookieStore;

// Only Browser uses the shared cookies; HTTP still uses the HTTP downloader.
let store = RedisCookieStore::new("redis://127.0.0.1:6379")?;
let browser = Browser::new().with_cookie_store(store);
let downloader = halo::harbor::downloader::Downloader::new().with_browser(browser);
let scheduler = halo::harbor::Memory::new().with_modes([Mode::Http, Mode::Browser])?;
let engine = worker::Engine::new(worker::Config::default())
    .with_scheduler(scheduler)
    .with_downloader(downloader);
```

For a custom `CookieStore`, implement `async fn load` and `async fn save` directly, without
`#[async_trait]`. The async methods of `Scheduler`, `Init`, `Download`, `Store`, and `Spider`
also use native Rust syntax.

For a virtual list with a fixed height, set `scroll.key` on `spider.start` or
`graph.edges[].request` to a business identifier extracted by the target node:

```yaml
spider:
  name: article_list
  start:
    - node: list
      url: https://example.com/list
      download_mode: browser
      scroll:
        key: "$fields.links"
        max_rounds: 10
        wait_ms: 500
        stable_rounds: 2
      block_resources: [image, font, media]
graph:
  nodes:
    list:
      fields:
        links:
          selectors:
            - kind: css
              expr: "article a::attr(href)"
```

The initial render and every scroll after `wait_ms` each yield the full current DOM. The next scroll
waits for processing of the previous response. The final stable render is parsed too. `max_rounds`
excludes the initial render: the example parses up to 11 responses but settles one Request.
`timeout` covers the visit; `max_body_bytes` applies to each DOM. `preview(request)` shows the last render inspected.

- Set `key` to `$fields.name` or `$binds.name`, yielding a scalar ID or array of IDs. Nulls and
  blank strings are ignored; objects and nested arrays are invalid. The initial render sets the baseline.
  Stop after `stable_rounds` consecutive scrolls with no new IDs across this visit. A new ID resets
  the counter. Reappearing IDs are not new.
- Without `key`, stop after `stable_rounds` consecutive scrolls without height growth. Code-mode
  scrolling uses height. Without `scroll`, Browser yields one response.
- Scroll keys do not deduplicate outputs. Use `before_scheduler.dedup` on detail Requests or
  `before_item.dedup` for Items. See `examples/rules-x-profile.yaml`.

When implementing `Download`, return `impl Stream<Item = Result<Response, downloader::Error>> + Send`
from `fetch`. Use `futures_util::stream::once(async move { ... })` for a single response.
Poll on demand and drop the stream when stopping early.

`scroll` is Browser-only; HTTP rejects it during configuration or download rather than silently ignoring it.
HTML next-page links remain ordinary Rules pagination: extract the link with a CSS field and create the
next Request through `when` and a Request edge. API pagination uses the same edge flow with JSON fields.

Set `block_resources` on a `spider.start` entry or `graph.edges[].request` to filter one Browser
navigation, including scrolling. Omit it to allow all resources. The supported types are `image`,
`font`, `media` (audio/video) and `stylesheet`. Chrome's resource type, not the URL extension,
determines what is blocked. Documents, scripts, XHR and Fetch remain available. The filters do not
affect login, later requests or Item attachments. Blocking a resource does not trigger a retry.
Check layout, scrolling and wait conditions if the page depends on those resources.

```rust
use halo::harbor::net::{Mode, Request, Resource};

// Block only images and fonts on this page.
let request = Request::new("https://example.com/list")?
    .with_mode(Mode::Browser)
    .with_block_resources([Resource::Image, Resource::Font]);
```

Memory uses the internal identity `local` and does not register or heartbeat. For Redis, MySQL,
and PostgreSQL, set the Worker ID, host, and version on the Scheduler before opening it.
All four schedulers reject an empty mode list immediately in `with_modes`.

Media normalization does not download files by itself. Choose one source of attachment settings:

- When creating a Code trace, pass an `item::attachment::Config` to `.with_attachment_config(config)`
  on either `engine::Engine` or `worker::Engine`.
- With `.with_rules(...)` or `.with_load(...)`, use only `spider.attachment` in the task DSL.
  Enable both `spider.attachment.enabled` and `node.fields.<name>.download` to download the field.
  Mixing either mode with `.with_attachment_config(...)` fails at startup, even if the DSL
  omits attachment settings.

Both modes support custom downloaders. By default, each attempt has 60 seconds to process
all attachments of one Item. The size limit is 64 MiB per file.

Harbor attaches one `before_item.download` instance by default. It does not accept `key`.
To change its order, add `{name: download, hook: before_item, order: 125}` to the node's
`middlewares`. Set `download: true` on each field you want to download. Configure attachment
retries and backoff in `spider.attachment.retry`.

Use `.with_middleware("download", ...)` to control the step before downloading.
Return `Next::Continue(item)` from `before_item` to apply the attachment configuration.
`Next::Skip` filters out the entire Item. Set `skip: true` on the Item's `download`
middleware to keep the Item and skip only the download step.

For custom storage,
import `AttachmentDownloader` and `Config` from `halo::harbor::item::attachment`. Annotate
the impl with `#[async_trait]`, implement
`async fn download(&self, item: &dyn Item, config: &Config) -> Result<item::Values, item::Error>`,
and use `.with_attachment_downloader(downloader)`.

Read the media fields selected by `item.state().download_fields()`. Enforce `timeout`
(milliseconds) and `max_body_bytes` (bytes). Return only the selected media arrays, with the
same length and order as the input. Report the actual byte count in each object's `size`.
You may update `url`; omit `src` or keep its original value. For one cover image, return
for example `{"cover":[{"url":"data/media/cover.jpg","size":1024}]}`.

Harbor merges entries by position and applies the changes only after all results pass
validation. Failed attempts use the original Item for retries under `spider.attachment.retry`.
If retries run out, Harbor logs the error and continues submission with the original media.

Backend and API integrations can validate a complete rules document with `Config::validate()` or
validate one middleware declaration with `middleware::check(&spec)` before saving it.
