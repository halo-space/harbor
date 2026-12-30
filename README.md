# Harbor

[简体中文](README.zh-CN.md) | English

`Harbor` is a Rust crawler runtime for code-driven and YAML Rules-driven workloads. The same Engine
contract supports local execution and durable Redis, MySQL 9, or PostgreSQL scheduling.

## Highlights

- Code mode and YAML Rules mode share the same Spider, Request, Response, Item, Middleware, and Engine.
- Implement `Middleware`, `Load`, and `AttachmentDownloader` with `async fn` using
  [`halo::harbor::async_trait`](docs/usage.md#request-execution).
- Memory, Redis, MySQL, and PostgreSQL Scheduler implementations use one scheduling contract.
- HTTP downloading includes retries, bounded bodies, redirects, cookies, proxy/TLS settings, and
  deterministic response decoding.
- Browser downloading uses `thirtyfour` with Chrome/Chromium, rendered DOM responses, Session cookie
  reuse, and optional CSS waits.
- CSS and XPath share one HTML DOM. Deterministic CSS healing, RFC 9535 JSONPath, and explicit OpenAI-compatible JSON-object extraction are built in.
- Items use an independent Store contract; JSONL is the default local implementation.
- Optional `fastrace` instrumentation follows a sampled task run across Workers, including
  response bodies, parsing, child Requests and Item storage. See [runtime tracing](docs/usage.md#runtime-tracing).

## Quick Start

Requirements: Rust 1.97.0 or later.

Run the complete code-mode example:

```bash
cargo run -p examples --bin basic
```

Run the Rules example:

```bash
cargo run -p examples --bin rules
```

The examples also include a real fund data graph: `examples/rules-eastmoney-funds-daily.yaml`
collects the paged ranking plus daily detail pages, while
`examples/rules-eastmoney-funds-history.yaml` is intended for one initial historical-net-value
run. The daily/one-time schedule is created by the external task producer or Cron service; the Rules DSL
only describes the Request graph.

The Worker example is [examples/src/bin/worker.rs](examples/src/bin/worker.rs). It uses the Redis
Scheduler and Redis Load, then stays alive waiting for task configurations:

```bash
HARBOR_REDIS_URL=redis://127.0.0.1:6379 \
HARBOR_WORKER_ID=worker-01 \
cargo run -p examples --features redis --bin worker

# In a second terminal, submit one configuration to the same Redis instance.
HARBOR_REDIS_URL=redis://127.0.0.1:6379 cargo run -p examples --features redis --bin submit
```

The Cron or task producer writes validated `load::Message` values to the `harbor:task-config` Redis
list. The Worker consumes those configurations, creates the Trace and initial Requests, and then
uses the injected Redis Scheduler to claim and execute Requests. It does not create tasks by itself.

`halo-harbor-worker` is a generic long-running Worker library. The application assembles it with a concrete
Scheduler through `worker::Engine::with_scheduler(...)`; Memory, Redis, MySQL, and PostgreSQL are replaceable
Scheduler implementations and are not selected through Worker environment variables. For local code-mode
execution, use the core `halo::harbor::engine::Engine` directly.
Each Scheduler owns its own registration, heartbeat, claiming, recovery, and settlement behavior.

The smallest Engine assembly is:

```rust
let mut engine = halo::harbor::engine::Engine::new()
    .with_spider(BasicSpider::new())
    .build();

engine.start().await?;
```

`start()` keeps the Worker alive while the queue is empty and shuts down cleanly on SIGINT/SIGTERM.
The default runtime uses the in-memory Scheduler and writes Items as JSONL below `./data/items/`.
Redis, MySQL, or PostgreSQL replaces only the scheduling dependency; Item persistence remains independently
replaceable.

In an external application, select the Harbor crates you need. Keep the leading `=` to
pin the versions used by the examples in this repository:

```toml
[dependencies]
halo = { package = "halo-harbor", version = "=0.4.14" }
halo_harbor_contrib = { package = "halo-harbor-contrib", version = "=0.7.14", features = ["redis"] }
worker = { package = "halo-harbor-worker", version = "=0.5.14" }
macros = { package = "halo-harbor-macros", version = "=0.2.0" }
```

HTTP, Memory, Rules and JSONL work without extra features. Enable `browser` or `ai` on `halo`
or `worker` as needed. Select `redis`, `mysql` or `postgres` separately on `halo_harbor_contrib`.
Redis cookie sharing needs both `redis` and `browser` on contrib.

Use the core and contrib APIs through their respective crate roots:

```rust
use halo::harbor::Request;
use halo_harbor_contrib::scheduler::redis::Redis;
```

PostgreSQL scheduling uses the same contract:

```rust
use halo_harbor_contrib::scheduler::postgres::Postgres;

let scheduler = Postgres::new("postgres://user:password@127.0.0.1:5432/harbor")?;
```

Install `contrib/sql/postgres/schema.sql` before opening the Scheduler. The PostgreSQL backend does
not create or migrate operator-owned tables automatically.

`halo_harbor_contrib` is not re-exported as `halo::harbor_contrib`; the two crates remain
independent until a future facade is designed.

## Workspace

| Crate | Responsibility |
| --- | --- |
| `halo-harbor` | Core runtime, Engine, Scheduler contracts, HTTP downloader, Rules, selectors, and Item Store |
| `halo-harbor-macros` | Spider, handler, and Item derive macros |
| `halo-harbor-contrib` | Redis/MySQL/PostgreSQL Schedulers and distributed middleware implementations |
| `halo-harbor-worker` | Generic Worker library that runs the shared Engine with injected Scheduler, Downloader, Spider, Middleware, and Store |
| `examples` | Executable code-mode and Rules-mode examples |

## Documentation

- [Usage guide](docs/usage.md)
- [Architecture and current capabilities](docs/architecture.md)
- [Code-mode example](examples/src/bin/basic.rs)
- [Rules example](examples/src/bin/rules.rs) and [Rules configuration](examples/rules-newspaper.yaml)

## Development

```bash
cargo fmt --all -- --check
cargo test --workspace --all-targets
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets -- -D warnings
cargo doc --workspace --all-features --no-deps
```

Real-network, browser, and external-service acceptance tests are excluded from the default test flow. Run them explicitly with `--ignored` after preparing the required dependencies, for example:

```bash
cargo test --features browser --test eastmoney_funds -- --ignored --nocapture
cargo test --test json_selector -- --ignored --nocapture
cargo test --features browser --test x_profile -- --ignored --nocapture
cargo test --test x_account -- --ignored --nocapture
```

Browser tests require `WEBDRIVER_URL`; X API account tests require `X_USERNAME` and `X_BEARER_TOKEN`. A failure in an external acceptance test only reports an issue with that real service or environment; it does not indicate a failure in the default deterministic test suite.

The project uses the MIT license.
