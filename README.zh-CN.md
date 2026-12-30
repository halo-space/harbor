# Harbor

简体中文 | [English](README.md)

`Harbor` 是一个同时支持代码模式与 YAML Rules 模式的 Rust 爬虫运行时。同一套 Engine 合同可以运行在
本地内存调度、Redis 持久化调度、MySQL 9 持久化调度与 PostgreSQL 持久化调度中。

## 核心能力

- 代码模式与 Rules 模式共用 Spider、Request、Response、Item、Middleware 和 Engine。
- 自定义 `Middleware`、`Load`、`AttachmentDownloader` 时，从 `halo::harbor` 导入
  [`async_trait`](docs/usage.zh-CN.md#11-middleware)，直接实现所需的 `async fn`。
- Memory、Redis、MySQL、PostgreSQL Scheduler 使用同一套调度合同。
- HTTP 下载支持重试、响应体上限、重定向、Cookie、Proxy/TLS 和确定性字符集解码。
- Browser Downloader 使用 `thirtyfour` 驱动 Chrome/Chromium，支持渲染 DOM、Session Cookie 复用和 CSS 等待。
- 内置 CSS、CSS Healing、XPath、RFC 9535 JSONPath 和显式的 OpenAI-compatible JSON 对象提取。CSS 与 XPath 共用 HTML DOM。
- Item 使用独立 Store 合同，默认实现为本地 JSONL。
- 可选 `fastrace` 运行期追踪按任务运行采样，跨 Worker 查看响应正文、解析、子请求及 Item 写入结果。见[使用手册](docs/usage.zh-CN.md#运行期追踪)。

## 快速开始

运行环境：Rust 1.97.0 或更高版本。

运行完整的代码模式示例：

```bash
cargo run -p examples --bin basic
```

运行 Rules 示例：

```bash
cargo run -p examples --bin rules
```

示例中还包含一个真实基金数据流程：`examples/rules-eastmoney-funds-daily.yaml` 抓取带分页的
基金排行以及每日详情，`examples/rules-eastmoney-funds-history.yaml` 用于首次执行的历史净值抓取。
每天一次或只执行一次由业务任务生产者或 Cron 服务创建 Task，Rules DSL 只描述 Request 图。

Worker 示例位于 [examples/src/bin/worker.rs](examples/src/bin/worker.rs)。它使用 Redis Scheduler
和 Redis Load，启动后常驻等待任务配置：

```bash
HARBOR_REDIS_URL=redis://127.0.0.1:6379 \
HARBOR_WORKER_ID=worker-01 \
cargo run -p examples --features redis --bin worker

# 另开终端，向同一 Redis 实例提交一次任务配置。
HARBOR_REDIS_URL=redis://127.0.0.1:6379 cargo run -p examples --features redis --bin submit
```

Cron 或任务生产者将校验通过的 `load::Message` 写入 Redis 列表 `harbor:task-config`。Worker
消费配置后创建 Trace 和初始 Request，再通过注入的 Redis Scheduler 领取和执行 Request；Worker
本身不负责创建任务。

`halo-harbor-worker` 是通用的常驻 Worker 库。应用通过 `worker::Engine::with_scheduler(...)`
注入具体 Scheduler；Memory、Redis、MySQL 和 PostgreSQL 都是可替换的 Scheduler 实现，不由
Worker 通过环境变量选择。注册、心跳、领取、恢复和结算都由注入的 Scheduler 自己负责。
本地代码模式使用核心 `halo::harbor::engine::Engine`。

最小 Engine 装配方式：

```rust
let mut engine = halo::harbor::engine::Engine::new()
    .with_spider(BasicSpider::new())
    .build();

engine.start().await?;
```

`start()` 在队列为空时仍保持 Worker 运行，收到 SIGINT/SIGTERM 后再排空并关闭。
默认运行时使用 Memory Scheduler，并把 Item 以 JSONL 写入 `./data/items/`。Redis/MySQL/PostgreSQL Scheduler
只替换调度依赖，Item 持久化仍可独立替换。

外部应用按需选择 Harbor 包，保留版本号前的 `=`，锁定与本仓库示例一致的版本：

```toml
[dependencies]
halo = { package = "halo-harbor", version = "=0.4.14" }
halo_harbor_contrib = { package = "halo-harbor-contrib", version = "=0.7.14", features = ["redis"] }
worker = { package = "halo-harbor-worker", version = "=0.5.14" }
macros = { package = "halo-harbor-macros", version = "=0.2.0" }
```

HTTP、Memory、Rules 和 JSONL 默认可用。按需在 `halo` 或 `worker` 上启用 `browser`、`ai`。
在 `halo_harbor_contrib` 上分别选择 `redis`、`mysql`、`postgres`。通过 Redis 共享浏览器
Cookie 时，contrib 同时启用 `redis` 和 `browser`。

分别从各自的 crate 根使用核心和 contrib API：

```rust
use halo::harbor::Request;
use halo_harbor_contrib::scheduler::redis::Redis;
```

PostgreSQL 调度使用同一套 Scheduler 合同：

```rust
use halo_harbor_contrib::scheduler::postgres::Postgres;

let scheduler = Postgres::new("postgres://user:password@127.0.0.1:5432/harbor")?;
```

打开 Scheduler 前先安装 `contrib/sql/postgres/schema.sql`。PostgreSQL 后端不会自动创建或迁移
业务方管理的数据表。

当前不会把 `halo_harbor_contrib` 重新导出为 `halo::harbor_contrib`；两个 crate 保持独立，
未来再单独设计 facade。

## Workspace

| Crate | 职责 |
| --- | --- |
| `halo-harbor` | 核心运行时、Engine、Scheduler 合同、HTTP 下载、Rules、Selector 与 Item Store |
| `halo-harbor-macros` | Spider、处理函数与 Item 派生宏 |
| `halo-harbor-contrib` | Redis/MySQL/PostgreSQL Scheduler 与分布式中间件实现 |
| `halo-harbor-worker` | 通用 Worker 库，运行共享 Engine，并接收外部注入的 Scheduler、Downloader、Spider、Middleware 和 Store |
| `examples` | 可直接运行的代码模式与 Rules 模式示例 |

## 文档

- [使用手册](docs/usage.zh-CN.md)
- [架构与当前能力](docs/architecture.zh-CN.md)
- [代码模式示例](examples/src/bin/basic.rs)
- [Rules 示例](examples/src/bin/rules.rs)与[配置文件](examples/rules-newspaper.yaml)

## 开发验证

```bash
cargo fmt --all -- --check
cargo test --workspace --all-targets
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets -- -D warnings
cargo doc --workspace --all-features --no-deps
```

真实网络、浏览器和外部服务验收测试不会进入默认测试流程。确认对应依赖已经准备好后，使用 `--ignored` 显式执行，例如：

```bash
cargo test --features browser --test eastmoney_funds -- --ignored --nocapture
cargo test --test json_selector -- --ignored --nocapture
cargo test --features browser --test x_profile -- --ignored --nocapture
cargo test --test x_account -- --ignored --nocapture
```

其中 Browser 测试需要 `WEBDRIVER_URL`，X 账号接口测试需要 `X_USERNAME` 和 `X_BEARER_TOKEN`。外部测试失败只表示对应真实服务或运行环境未通过验收，不代表默认确定性测试失败。

项目使用 MIT License。
