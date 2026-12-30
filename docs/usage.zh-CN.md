# Harbor 使用手册

[项目 README](../README.zh-CN.md) | 简体中文 | [English](usage.md)

本文只介绍 Harbor 的使用方法：如何创建爬虫、如何编写 Rules、如何抓取列表和详情、如何保存 Item。

## 1. 准备项目

Harbor 使用 Rust 2024 edition。开发环境需要 Rust 1.97 或更高版本。

工作区内运行示例：

```bash
# 运行代码模式示例。
cargo run -p examples --bin basic

# 运行 Rules 模式示例。
cargo run -p examples --bin rules
```

在应用的 `Cargo.toml` 中按需选择以下依赖。Harbor 各包的版本号前保留 `=`，
锁定本手册使用的版本，避免 Cargo 自动选择其他补丁版本。

```toml
[dependencies]
# Harbor 核心公共入口提供 Engine、Request、Response、Item 和 Rules。
halo = { package = "halo-harbor", version = "=0.4.14" }

# 下方 Worker 示例使用 Redis 调度器和配置队列。
halo_harbor_contrib = { package = "halo-harbor-contrib", version = "=0.7.14", features = ["redis"] }

# 常驻 Worker 封装；本地代码模式可不依赖它。
worker = { package = "halo-harbor-worker", version = "=0.5.14" }

# macros 提供 #[macros::harbor] 和 #[derive(macros::Item)]。
macros = { package = "halo-harbor-macros", version = "=0.2.0" }

# 自定义 Load 的通道示例还用到了 sync。
tokio = { version = "1", features = ["macros", "rt", "fs", "signal", "sync"] }

# Worker 示例在应用入口输出配置校验和初始化错误。
tracing-subscriber = { version = "0.3", default-features = false, features = ["fmt"] }

# Item 派生宏和 JSON 响应解析需要 Serde 和 serde_json。
serde = { version = "1", features = ["derive"] }
serde_json = "1"
serde-saphyr = "3.0.0-rc.1"
```

仅使用 HTTP、Memory、Rules 和本地 JSONL 时，`halo` 和 `worker` 都不需要额外的 features。
按使用场景在相应依赖上添加 `features`，需要多项时合并到同一个数组：

| 场景 | 依赖 | features |
|---|---|---|
| 浏览器导航、等待、滚动或登录 | 本地使用 `halo`，常驻服务使用 `worker` | `["browser"]` |
| AI 提取 | 本地使用 `halo`，常驻服务使用 `worker` | `["ai"]`，再用 `.with_ai(openai)` 注入提供方 |
| Request 执行链路采样 | 本地使用 `halo`，常驻服务使用 `worker` | `["runtime-tracing"]`，再用 `.with_tracing(...)` 设置采样比例 |
| Redis 队列、存储、去重或限流 | `halo_harbor_contrib` | `["redis"]` |
| Redis 共享浏览器 Cookie | `halo_harbor_contrib` | `["redis", "browser"]`，Worker 同时启用 `browser` |
| MySQL 或 PostgreSQL 调度器 | `halo_harbor_contrib` | `["mysql"]` 或 `["postgres"]` |

`worker` 会将所选功能转发给核心库。校验 DSL 的生产端也要启用该任务用到的能力，
包括后续节点。比如东财列表用 HTTP，详情用 Browser，整个配置需要 `browser`。
未启用时配置校验会报错。启用 `browser` 后，还要在调度器上选择可领取的抓取模式。

核心 `halo::harbor::engine::Engine` 适合本地代码模式和 Rules 模式；常驻 Worker 服务使用
`worker::Engine`。核心 Engine 使用 `start().await`，Worker 使用 `run().await`；没有任务时持续
等待，有任务时继续执行，通过 Ctrl-C 或 SIGTERM 停止。Scheduler、Downloader、Spider、Middleware
和 Store 都从应用侧注入，Worker 不通过环境变量选择调度后端。

从 Harbor 0.3 起，使用 `use halo::harbor::async_trait;` 导入宏。
实现 `Middleware`、`AttachmentDownloader` 或 `Load` 时，在 `impl` 上添加 `#[async_trait]`，
无需单独依赖 `async-trait`。异步方法必须返回可跨线程执行的 Future，请勿使用 `?Send`。

### Worker 服务示例

Rules Worker 使用 `worker::Engine` 作为常驻服务入口。它从 `Load` 获取任务配置，通过注入的
Scheduler 执行 Request，队列为空时继续等待。完整且可编译的示例位于
[examples/src/bin/worker.rs](../examples/src/bin/worker.rs)：

```rust
use std::env;

use halo::harbor::net;
use halo_harbor_contrib::load::redis::Redis as RedisLoad;
use halo_harbor_contrib::scheduler::redis::Redis;
use worker::{Config, Engine};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 应用已有日志订阅器时不要重复初始化。
    tracing_subscriber::fmt().init();
    let redis_url = env::var("HARBOR_REDIS_URL")
        .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let scheduler = Redis::new(redis_url.clone())?
        .with_namespace("harbor")?
        .with_worker_id("worker-01")?
        .with_worker_host("worker-host")?
        .with_worker_version("worker-example")?
        .with_limit(2)? // 新 Worker 每次最多领取 2 条 Request。
        .with_modes([net::Mode::Http])?;
    let load = RedisLoad::new(redis_url, "harbor:task-config")?;

    // 允许多次领取，最多同时执行 8 条 Request。
    Engine::new(Config { concurrency: 8, ..Config::default() })
        .with_scheduler(scheduler)
        .with_load(load)
        .run()
        .await?;
    Ok(())
}
```

Cron 或任务生产者将校验通过的 `load::Message` 写入 Redis 列表 `harbor:task-config`。Worker
消费配置后创建 Trace 和初始 Request，再通过注入的 Scheduler 领取 Request。Worker 本身不创建
任务。每个在线进程使用唯一的 Worker ID，使用 Ctrl-C 或 SIGTERM 停止。

如果起始地址写成 `url: {from: "$vals.entry"}`，提交前将完整地址放入 `message.snapshot.params["entry"]`。
`Message::validate()` 和 Redis Load 的 `push` 会检查所有起始地址、`vals` 引用及请求头、Cookie 和请求体模板。
校验失败时配置不会写入 Redis。

在工作区根目录运行，两个终端使用相同的 Redis 地址（默认 `redis://127.0.0.1:6379`）：

```bash
# 终端一：启动常驻 Worker。
cargo run -p examples --features redis --bin worker

# 终端二：每次提交产生一个新的 trace_id。
cargo run -p examples --features redis --bin submit
```

[生产端](../examples/src/bin/submit.rs) 读取 [rules-worker.yaml](../examples/rules-worker.yaml)。
成功后查看 `./data/items/output/example_page/*.jsonl`。初始化失败时按日志里的
`task_id`、`trace_id` 和 `phase` 排查；修正后重新提交配置。

默认 Rules Worker 省略 Item edge 的 `fn` 即调用 `item`。`fn: save` 需要通过
`.with_spider(...)` 注入注册了 `save` 的 Spider，见 [报纸示例](../examples/src/bin/rules.rs)。
AI 选择器使用 `worker::Engine::new(config).with_ai(openai)` 注入提供方。
不同解析能力的 Worker 请使用独立的配置队列和 Request 队列，抓取模式只区分 HTTP 和 Browser。
核心 Engine 的配置来源二选一：传入固定 DSL 用 `.with_rules(rules)`，从队列读取用 `.with_load(load)`。
选定静态规则后没有 `with_load` 入口。先设置 `with_load` 再调用 `with_rules`，会在启动时、
读取第一条配置前报错。常驻 Worker 使用 `.with_load(load)` 接收动态配置。

抓取模式只在 Scheduler 上配置。Memory、Redis、MySQL 和 PostgreSQL 默认只领取 HTTP 请求。
`.with_modes([...])?` 替换整个模式集合，重复值自动去重，空列表在配置时直接报错。
通过 `.with_scheduler(scheduler)` 把配置好的调度器传给 Worker；不传时使用默认 Memory。

静态 Rules 和动态加载的任务都按 `spider.topic`、
Engine 的 `.with_topic(...)`、`spider.name` 的顺序选择第一个已配置的存储主题。

`with_modes(...)` 只声明可领取的抓取模式，不控制附件下载。使用 `Http::new()` 时只声明
`[Mode::Http]`；要同时抓取 HTTP 和 Browser，请启用 `browser` 并使用支持两者的 Downloader。
框架不会根据页面内容自动切换模式。

自定义 Downloader 仅在不支持请求的抓取模式时返回 `downloader::Error::UnsupportedMode`。
Worker 会停止读取配置和领取请求，归还这条请求及尚未开始执行的请求，等待运行中的请求结束后返回错误。
归还不消耗重试或重新入队额度，不记录执行失败。修正配置后，同一 Worker ID 仍可领取它。
Memory 只在当前进程内保留队列，重启进程不能恢复。不要用未修正的配置循环重启。

自定义 `Load::load()` 时，队列暂时为空就等待；返回 `Ok(None)` 表示数据源已结束，Worker
不再读取配置，仍会继续领取 Request。返回 `Ok(Some(message))` 时消息已消费，校验或初始化
失败不会自动回队列。收到停止信号后，Worker 停止读取新配置，等待已取得的配置完成初始化。

### 运行期追踪

Worker 启用 `worker/runtime-tracing`，单机运行启用 `halo/runtime-tracing`。
沿用上例的 `scheduler` 和 `load`，在 Rust 入口配置一次，不用改任务 YAML：

```rust
use halo::harbor::trace::Tracing;

// 按整轮任务采样约 10%，全量使用 Tracing::all()。
let tracing = Tracing::sample(0.1)?
    .with_endpoint("http://127.0.0.1:4317") // OTLP/gRPC
    .with_service_name("harbor-worker")
    .with_sensitive_fields(["session_ticket", "app_secret"]); // 追加业务敏感字段

Engine::new(Config { concurrency: 8, ..Config::default() })
    .with_scheduler(scheduler)
    .with_load(load)
    .with_tracing(tracing)
    .run()
    .await?;
```

使用 OTLP/HTTP 时填写完整地址，如 `http://127.0.0.1:4318/v1/traces`。同进程共用首个
服务地址和服务名。应用已自行安装 `fastrace` Reporter 时不要设置 `with_endpoint`，
由应用退出前调用 `fastrace::flush()`。单机模式在 `.build()` 后调用 `.with_tracing(tracing)`。

- 省略 `with_tracing` 不记录本机执行。`Tracing::sample(0.0)?` 不采样新任务，但仍记录
  其他 Worker 已采样的请求。所有参与的 Worker 都启用追踪才能看到完整链路。
- 用 `crawler.trace_id` 或 `crawler.task_id` 搜索。`crawler.init` 只覆盖初始化和首批输出，
  后续请求通过 `parent_span_id` 关联。重领创建新的 `crawler.request`，用 `crawler.version`
  和 `crawler.worker_id` 区分。整轮观测耗时为已上报 Span 最晚结束减最早开始，不代表任务终态。
- `downloader.fetch` 记录正文和 `response.index`。Browser 首屏与每次滚动分别记录 DOM，
  解析重试不会重复记录。按原始字节数判断，超过 1 MiB 只展示脱敏后前 2 KiB，
  查看 `response.body_bytes`、`response.truncated` 或 `response.omitted`。
- 在 `executor.parse` 查看 `fields`、`binds`、`when` 事件，沿 `scheduler.push` 查看子请求，
  沿 `item_store.submit` 查看 Item 和写入结果。未命中或过滤的分支不会产生子请求。
- 密码和短凭据隐藏，Cookie 只显示名称，长 Token/API Key 仅保留首尾各 4 个字符。
  无法安全处理的正文只展示元信息。避免在任务标识、URL 路径和自由文本中放入秘密，
  使用受限的追踪服务，并在服务端配置访问权限、接收大小和保留期。

### 自定义任务来源

例如，应用已有 Tokio 通道时，可以用它传递任务配置，并用 Memory 调度 Request：

```rust
use halo::harbor::{Memory, async_trait};
use halo::harbor::load::{Error, Load, Message};
use tokio::sync::{Mutex, mpsc};

struct Queue(Mutex<mpsc::Receiver<Message>>);

#[async_trait]
impl Load for Queue {
    async fn load(&self) -> Result<Option<Message>, Error> {
        // 空队列继续等待；所有发送端关闭且消息读完后，recv 才返回 None。
        Ok(self.0.lock().await.recv().await)
    }
}

// 应用保留发送端，用它发送校验通过的 Message。
let (sender, receiver) = mpsc::channel(16);
// 将共享句柄交给 Worker，应用保留 scheduler 用于清理历史记录。
let scheduler = Memory::new();
let engine = worker::Engine::new(worker::Config::default())
    .with_scheduler(scheduler.clone())
    .with_load(Queue(Mutex::new(receiver)));
```

应用自行安排清理周期。比如保留两天，在应用的定时任务中调用
`scheduler.cleanup(now_millis - 2 * 86_400_000)`，其中 `now_millis` 是当前 Unix 毫秒时间戳。
只有已离开队列、不在执行、且所有版本的完成时间都早于截止时间的 Request 才会清理。
返回值是清理的 Request 数，累计完成和失败计数不变。单独调用 `Memory::new()` 会创建另一条独立队列。

`worker::Config.concurrency` 控制同时执行的 Request 数。Memory、Redis、MySQL 和
PostgreSQL 都在调度器上用 `.with_limit(n)?` 设置单次领取上限，默认 5，必须大于 0。
每次最多领取 `min(空闲并发数, scheduler.limit())` 条。例如并发为 8、上限为 2 时，
可以分四次领满 8 条；已有 7 条在执行时，下一次最多领 1 条。

持久化调度器只在首次注册 Worker ID 时使用配置值。同 ID 重启时立即使用存储中的
`limit`，运行中通过心跳同步调整。直接调用 `next_requests(n)` 也受调度器上限约束。

Redis、MySQL、PostgreSQL 使用相同的 Worker ID 重启时，先确认旧进程已离线。如果它仍有
`processing` 请求，新进程注册会被拒绝，即使新进程支持的抓取模式不同。通过同一 `namespace` 中另一个已打开的
调度器执行 `scheduler.recover_worker("worker-01").await?`，回收完成后再启动同 ID 的进程。
不必等其他 Worker 执行完这些请求。心跳超时或租约到期都不会自动回收请求。

同一条 Request 有两个独立的配置：

- `with_retry(3, [1_000, 3_000])`：当前 Worker 上的阶段失败后最多再试 3 次，成功即停止。
  退避时间单位为毫秒，数组用完后沿用最后一个值。不增加 `requeue_count`。
- `with_requeue_limit(2)`：当前 Request 失败结算后，最多重新入队 2 次。
  取值为 `0..=128`，默认 0。首次领取不算重新入队。

未配置抓取重试时，GET、HEAD、PUT、DELETE、OPTIONS 遇到临时网络错误或 HTTP 408、429、
500、502、503、504、509、512 至 599（包括 514）时，当前 Worker 最多再试 3 次，依次等待
1、3、5 秒。有效的 `Retry-After`（秒数或 HTTP 日期）指定更长等待时间时，按它等待。
POST、PATCH 不自动重发，确认请求可以安全重复后再显式配置。解析和 Item 不继承这组默认值。

每次抓取尝试都从领取时的 Request 重新执行 `before_download`。重试先等待退避，再遵守
`rate_limit` 的间隔。自定义中间件每次都要设置本次所需的参数，不会继承上次尝试对 Request 的改写。

在起始请求或后续请求的 `middlewares` 中配置 `error_download` 可覆盖默认值。例如只对
429 和 503 重试，并在第一次失败后等待至少 2 秒：

```yaml
middlewares:
  - hook: error_download
    name: retry
    args:
      count: 2
      backoff: [2000, 5000]
      statuses: [429, 503]
```

`statuses` 是替换名单，省略时使用内置名单，`[]` 仅关闭 HTTP 状态码重试。`count: 0`
或在该实例上写 `skip: true` 可关闭抓取重试。未列入名单的异常状态（如 404）或重试耗尽的响应
在 `after_download.validate` 处失败，不进入解析。最终失败只记一次节点 `download`。
`before_parse` 留给业务内容判断；主动返回 `Next::Skip` 才按内容过滤记入 `filter`。

在起始请求或后续请求的 `middlewares` 中，分别配置字段选择器和整次解析的重试次数：

```yaml
middlewares:
  # 只重试报错的选择器，最多 2 次，依次等待 100、300 毫秒。
  - name: retry
    hook: error_selector
    args: {count: 2, backoff: [100, 300]}
  # 后续解析报错时，等待 500 毫秒后重新解析当前 Response 一次。
  - name: retry
    hook: error_parse
    args: {count: 1, backoff: [500]}
```

两项默认都不重试，次数互不占用。`with_retry(...)` 或未指定 `hook` 的 `retry`
为各阶段设置相同参数，但分别计数。单节点调试不自动重试。

- `error_selector` 按行、按选择器计数。只重试执行异常，不重复计算已成功的依赖字段。
  未命中时直接尝试下一条选择器，全部未命中才使用 `default`。异常耗尽后直接按 Request
  失败处理，不再触发 `error_parse`。是否重新入队由 `requeue_limit` 决定。
- `error_parse` 重试整个解析过程，复用当前 Response，不重新抓取页面。
  字段从头计算，每条选择器重新计数，AI 可能再次调用。`before_item.validate`
  未通过只过滤当前 Item，不触发上述重试。

DSL 在 `spider.start[*]` 和 `graph.edges[*].request` 上设置 `requeue_limit`。
`requeue_count` 是调度器维护的实际次数，不是 DSL 配置项。

例如 `requeue_limit: 1`，第一次执行失败并结算后，`requeue_count` 变为 1：

- Memory 只有 `local` 一个执行者，允许它再领一次。
- Redis、MySQL、PostgreSQL 排除这条 Request 已经失败过的所有 Worker ID。若只有 A 在线，
  A 失败后请求保持 `pending`，等待同一队列中支持该抓取模式的 B。A 用同一 ID 重启也不能重领。
  等待不会消耗次数。B 再失败则额度耗尽，这条请求变为 `failed`。

如果持久化队列长期只运行一个 Worker，保持 `requeue_limit` 为 0，按需用 `with_retry(...)` 调整本机重试。

### 持久化 Worker 验收

使用同一份 Rules 配置和 Redis Scheduler 进行真实运行时，Worker 进程被强制终止后，Redis 会保留尚未结算的
Request。外部健康检查确认旧 Worker 离线后，另一个已打开的 Scheduler 调用
`recover_worker("worker-01")`，再启动 Worker 02，未完成 Request 会继续被消费，已完成的 Request 不会重复执行。

真实验收还覆盖了失败重试：设置 `requeue_limit: 1` 后，Worker 01 的第一次失败会把 Request 重新放回队列并将
`requeue_count` 置为 1，Worker 02 可以重新领取；第二次失败后 Request 进入 `state = 3`，并增加节点的
`download` 失败统计。这个过程不会把失败 Request 误记为成功。

本次真实 Redis 验收结果：Worker 01 崩溃后回收 1 条 Request，Worker 02 接管后 ready/processing 队列均归零；
重启场景的 420 条 Request completion 全部成功。失败场景按 `requeue_limit: 1` 完成一次重新入队后进入最终失败。

核对业务完整性时，不要只看成功结算数。东财示例每个 Trace 取 2 页、每页 3 条，每条详情应写入
1 条 Item。按 `trace_id` 检查 `ranking.done=2`、`detail.done=6`、`items.done=6`，
再用 `request_id` 和基金代码核对详情与 Item 是否一一对应。8 个 Trace 应有 64 条 Request 和
48 条 Item；不同 Trace 可以重复采集同一基金。

## 部署注意事项

Harbor 不会替应用启动 Redis、MySQL、PostgreSQL、Chrome 或 WebDriver。启动 Engine 前需要先
准备所需服务，并由应用代码显式装配对应的 Scheduler。`CRAWLER_REDIS_URL`、
`CRAWLER_MYSQL_URL`、`CRAWLER_POSTGRES_URL` 可以用于测试或启动脚本，但 Harbor 不会自行从
环境变量选择调度后端。

### 外部服务要求

- Memory Scheduler 不需要外部服务。默认 JSONL Store 使用本地目录；如果进程或容器重启后仍要
  保留数据，需要挂载可写的持久化目录。
- Redis Scheduler 需要一个 Redis 7+ 单实例主节点。当前多 key Lua 操作不支持 Redis Cluster。
  生产环境建议开启 AOF、使用 `noeviction`，并挂载 Redis 数据目录，否则持久化配置没有实际作用。
- Redis 去重中间件需要 RedisBloom。Redis Stack 已内置 RedisBloom；普通的 `redis:7-alpine`
  可以用于 Redis Scheduler 和 Redis Store，但不提供去重所需的 `BF.EXISTS`、`BF.INFO`
  和 `BF.INSERT`。
- MySQL Scheduler 需要 MySQL 9，PostgreSQL Scheduler 需要 PostgreSQL 17。启动 Scheduler
  前必须先安装对应表结构：

  ```bash
  mysql --protocol=tcp -h 127.0.0.1 -u crawler -p harbor \
    < contrib/sql/mysql/schema.sql

  psql "$CRAWLER_POSTGRES_URL" -f contrib/sql/postgres/schema.sql
  ```

  `open()` 只校验表结构，不自动建表。待领取或执行中的请求需要保留对应的 `completions` 记录。

### Docker 示例

下面是本地开发示例；生产环境应使用私有网络、密钥管理、数据卷和受限端口：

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

如果 Worker 也运行在 Docker 容器中，`127.0.0.1` 指向的是 Worker 容器自身。Scheduler DSN
应使用 Compose 服务名或内部 DNS 名称，例如 `redis://harbor-redis:6379` 或
`mysql://crawler:password@harbor-mysql:3306/harbor`。不要把密码或 Token 提交到源码或镜像层。

### Worker 与本地文件

每个在线 Worker 都必须使用唯一且稳定的 Worker ID，不能让两个在线进程共用同一个 ID。正常停止
请发送 SIGINT（Ctrl-C）或 SIGTERM。Worker 停止读取新配置和发起新的领取，已发出的领取仍等到返回。
已领取的 Request 按原策略执行到成功或重试耗尽，完成 Item 提交及请求结算后再关闭 Scheduler。
停机本身不会导致 Request 归还或重新入队。若收到信号时仍需退避 60 秒，Worker 会等完再重试。
部署时请为退避、`Retry-After`、限速和实际处理预留足够的退出时间，避免日常使用 `SIGKILL`。

如果 Item 输出或人工处理文件需要跨容器保留，应把配置的 JSONL 目录以及 `data/items/snapshots`
挂载到持久化存储。

Browser 模式还需要 Worker 能访问兼容的 Chrome/Chromium 和 WebDriver；纯 HTTP 部署不需要这些
依赖。Browser Session 是 Worker 本地临时状态，Worker 重启后不会从 Scheduler 恢复浏览器进程或
Cookie 会话。

## 2. 代码模式

代码模式适合需要在 Rust 中自由编写解析逻辑的爬虫。

### 2.1 最小代码

```rust
use halo::harbor::{engine, net};

// #[macros::harbor] 为 Spider 注入框架需要的运行能力。
#[macros::harbor]
struct ExampleSpider;

#[macros::harbor]
impl ExampleSpider {
    // 返回当前爬虫的名称。
    fn name(&self) -> &str {
        "example"
    }

    // 返回起始 URL。每个 URL 会生成一条初始 Request。
    async fn start_urls(&self) -> Vec<String> {
        vec!["https://example.com".to_string()]
    }

    // index 是默认的页面处理入口。
    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        // 解析当前页面的 CSS 文档。
        let soup = response.css()?;

        // 读取页面标题；没有标题时使用当前 URL。
        let title = soup
            .find("h1")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .map(|node| node.text())
            .unwrap_or_else(|| response.url.clone());

        // 批量提交 Item。这里提交一个 Item，因此仍使用 Vec。
        self.tx.item(vec![ExampleItem::new(title)]).await?;
        Ok(())
    }
}

#[derive(serde::Deserialize, serde::Serialize, macros::Item)]
#[serde(deny_unknown_fields)]
struct ExampleItem {
    // 业务字段会写入最终 JSONL。
    title: String,

    // state 是框架字段，不写入业务数据。
    #[serde(skip)]
    state: halo::harbor::item::State,
}

impl ExampleItem {
    // 创建一条 Item。
    fn new(title: String) -> Self {
        Self {
            title,
            state: halo::harbor::item::State::default(),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 默认使用内存调度器、HTTP Downloader 和本地 JSONL Store。
    let mut engine = engine::Engine::new()
        .with_spider(ExampleSpider::new())
        .build()
        .with_concurrency(8);

    // 启动爬虫。
    engine.start().await?;
    Ok(())
}
```

默认 Item 文件写入：

```text
./data/items/output/<task_id>/<yyyy-mm-dd-HH>.jsonl
```

每行只保存框架 Item ID 和业务数据：

```json
{"id":"...","data":{"title":"示例标题"}}
```

### 2.2 提交下一条 Request

```rust
use halo::harbor::net::Request;

// 使用独立的绝对地址创建请求。
let detail_url = "https://example.com/detail/1";

// detail 是当前 Spider 已注册的处理函数。
let request = Request::new(detail_url)?
    .with_node("detail")
    .with_header("Accept", "text/html")?
    .with_timeout(10_000) // 单次下载超时，单位毫秒。
    .with_max_body_bytes(1024 * 1024)
    .with_val("source", "news")
    .with_retry(3, [1_000, 3_000]) // 在当前 Worker 内重试。
    .with_requeue_limit(2); // 失败结算后，最多再入队两次。

// 批量提交下一跳 Request。
self.tx.request(vec![request]).await?;
```

### 2.3 读取 Response

`response.url_join` 只返回完整地址。需要继续抓取时，直接用 `response.follow`，
它会基于最终页面地址补全链接，创建不带请求体的 GET，并继承 `task_id`、`trace_id` 和 `vals`。
同源跟随保留 `Accept` 等普通请求头，不继承 `Content-Length`、`Content-Type` 等请求体相关头。
`Range`、`If-Range` 及 `If-Match`、`If-None-Match`、`If-Modified-Since`、`If-Unmodified-Since`
也不会传给新链接。需要分段读取时，在新请求上显式设置 `.with_header("Range", "bytes=0-31")?`。
跨源跟随不继承原请求头。Cookie 按目标地址匹配。

下载前用 `Request.vals` 传递业务字段。`Response::new` 会继承这些值，`after_download`
和 `before_parse` 可以更新或删除 `Response.vals` 中的业务字段。解析时，代码模式的
`response.follow()` 和 Rules 的 `$vals` 都使用更新后的值，`Tx` 不会补回被中间件删除的字段。

只供当前请求使用的参数用 `.with_kwarg("key", value)` 设置，在 `response.kwargs` 中读取。
`response.follow()` 不会把 `kwargs` 传给下一跳。需要跨节点传递时用 `.with_val("key", value)`。

```rust
// 只需要保存完整链接。
let url = response.url_join("/detail/1")?;

// 需要继续抓取详情页。
let next = response.follow("/detail/1")?.with_node("detail");
self.tx.request(vec![next]).await?;
```

```rust
// 解析一次 HTML。位置选择器使用 Harbor 的 CSS 入口。
let soup = response.css()?;
let cells = halo::harbor::selector::css::select(
    &soup, "table.info tr > td:first-of-type", &Default::default(),
)?;

// 借用同一份 DOM，多条 XPath 复用该页的索引。
let xpath = halo::harbor::selector::xpath::Document::new(&soup)?;
let names = xpath.select("//table[contains(@class,'info')]//tr/td[1]")?;
let links = xpath.select("//a/@href")?;

// JSON 解析保留数字、布尔值、对象和数组的原始类型。
let document: serde_json::Value = response.json()?;

// 使用 JSONPath 读取 JSON 字段。
let values = halo::harbor::selector::json::select(&document, "$.data.items[*].id")?;

// 读取响应文本。
let text = response.text()?;
```

## 3. Rules 模式

Rules 模式用 YAML 配置起始请求、节点、字段、绑定、下一跳和 Item Schema。

Rules 顶层只有三个业务块：

```yaml
# 爬虫和起始 Request。
spider: {}

# 页面节点和节点之间的 Request / Item 流转。
graph: {}

# 最终 Item 字段类型和校验规则。
item: {}
```

### 3.1 启动 Rules

```rust
use std::path::PathBuf;

use halo::harbor::{config, engine, net};

#[derive(serde::Deserialize, serde::Serialize, macros::Item)]
#[serde(deny_unknown_fields)]
struct Article {
    // 这些字段由 Rules 的 edge.vals 映射。
    title: String,
    content: String,
    url: String,

    // state 是框架字段，不写入最终 Item。
    #[serde(skip)]
    state: halo::harbor::item::State,
}

#[macros::harbor]
struct ArticleSpider;

#[macros::harbor(item = Article)]
impl ArticleSpider {
    // Rust Spider 名称。
    fn name(&self) -> &str {
        "article"
    }

    // 仅代码模式使用 index；Rules 模式直接解释 DSL node。
    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }

    // Rules 的 Item edge 可以通过 fn: save 调用这个函数。
    #[item]
    async fn save(&self, item: Article) -> Result<(), halo::harbor::Error> {
        // Item 仍通过统一的 Tx 提交。
        self.tx.item(vec![item]).await
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 读取并校验 YAML Rules。
    let path = PathBuf::from("rules.yaml");
    let rules = config::Config::load(path).await?;

    // Rules 需要关联一个 Rust Spider 类型。
    let mut engine = engine::Engine::new()
        .with_rules(rules)
        .with_spider(ArticleSpider::new())
        .build()
        .with_concurrency(8);

    // 启动 Rules 爬虫。
    engine.start().await?;
    Ok(())
}
```

**单节点调试**

用 `preview(request)` 抓取并解析当前节点，不会自动跟进下一跳。只需解析已有的
`Response` 时，用 `rules.preview_response(response).await?`，不会打开 Downloader。
手动指定节点可传入 `Request::new(url)?.with_node("detail")`；要复用 DSL 起始参数，
用 `initial_requests`。下例假设列表节点会生成指向 `detail` 的请求。

```rust
use halo::harbor::{config::Config, engine::Engine};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 读取 DSL，沿用第一个有效起始请求的抓取模式、请求头和其他参数。
    let config = Config::load("rules.yaml").await?;
    let start = config.initial_requests("demo", config.next_trace_id(), Default::default())?
        .into_iter().next().ok_or("no start URL")?;
    let mut rules = Engine::new().with_rules(config);
    let list = rules.preview(start).await?;
    println!("requests={} errors={}", list.requests.len(), list.errors.len());

    // 按字段和实际尝试顺序查看匹配结果，不打印可能含有敏感信息的表达式。
    for (field, attempts) in &list.matches {
        for m in attempts {
            println!("{field}[{}] {} {} count={} each={:?} row={:?}",
                m.index, m.selector, m.kind, m.count, m.each.as_deref(), m.row);
            if let (Some(score), Some(min)) = (m.score, m.min) {
                println!("  score={score:.3} min={min:.3}");
            }
        }
    }

    // 只选一条详情请求继续，保留列表节点传下来的 vals。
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

- `fields`、`binds` 保存成功的结果。选择器没匹配到值时仍按字段的默认值处理。
  提取或计算出错时，查看 `errors` 中的 `stage`、`field`、`index`、`depends` 和 `message`。
  依赖失败的 Item 字段会省略，其他字段保留；真正的空值仍按 `item.schema` 校验。
- `matches` 只记录实际执行的选择器。`selector` 是类型（`css`、`xpath`、`json`、`regex` 或 `ai`），
  `kind` 是匹配结果。`index` 从 0 开始，`expr` 是
  原表达式。`exact` 表示直接提取成功，`healing` 表示相似匹配成功，成功后不再尝试后面的规则。
  `miss` 表示没有提取到可用值，默认值不算命中。`error` 表示执行出错，按 `field` 和 `index` 查 `errors`。
- `matches` 和 `errors` 中的 `each` 表示行来源（例如 `$fields.rows`），`row` 是从 1 开始的
  原始行号。即使前两行被跳过，第 3 行仍显示 `row=3`。页面级结果没有这两个值；
  行来源本身解析失败时只有 `each`，没有 `row`。`index` 仍是从 0 开始的选择器、边或输出位置。
- `count` 是提取到的有效值数量，不计缺列占位。例如 `$.rows` 取到一个非空数组算 1 次，
  `$.rows[*].code` 在三行中取到两个值算 2 次。只有实际执行了 CSS Healing 才有最高相似度
  `score` 和阈值 `min`；低于阈值仍能看到分数，并继续尝试下一个选择器。
- `edges` 按原图顺序列出本节点的分支。`matched` 为 `Some(true)`、`Some(false)` 或
  `None`（条件无法判断）。`requests` 和 `items` 是候选结果，校验不通过的行也能查看。
  配置或输入无效时返回 `Err`；执行异常请检查 `errors`，未取得响应时 `response` 为 `None`。
- 不启动 Worker，不入队、不写去重指纹、不执行框架重试、附件下载、Spider 的 Item 函数或 Store。
  自定义中间件默认不参与；仅对需要的钩子和实例在 `Middleware::preview` 中返回 `true`，
  `order` 和 `skip` 仍生效。真实抓取、AI 提取和允许执行的自定义代码仍可能访问外部服务。
  请勿输出含凭据的完整 Request 或 Response。

## 4. Spider 配置

```yaml
spider:
  # Rules 任务名称。
  name: article

  # 可选存储主题。未配置时使用 Engine 的 with_topic，再回退到 spider.name。
  topic: article

  # 可选配置版本。
  version: "1"

  # 默认 Request 优先级。
  priority: 0

  # 允许抓取的域名。
  allowed_domains:
    - example.com

  # 可选业务时区。
  timezone: Asia/Shanghai

  # 起始 Request。node 必须存在于 graph.nodes。
  start:
    - node: index
      url: "https://example.com"
      method: GET
      timeout: 30000
      vals:
        source: homepage
```

`spider.topic` 与 `spider.name` 同级。按任务来源选择第一个已配置的存储主题：

- Rules（`.with_rules(...)` 或 `.with_load(...)`）：`spider.topic` → Engine 的 `.with_topic(...)` → DSL 的 `spider.name`。
- 代码模式创建 Trace：Engine 的 `.with_topic(...)` → Rust Spider 的 `name()`。

框架把最终值写入初始 Request 的 `vals.topic`，后续 Request 自动继承。Item Store 从
`Payload.vals["topic"]` 读取它进行路由。Payload 不会复制其他 Request `vals`。
自定义下载器和中间件可以更新业务字段，但不能新增、删除或改写 `vals.topic`。
`start` 和 Request edge 不能覆盖这个值。

`spider.start` 和后续 Request 都在入队前执行各自配置的 `before_scheduler`。起始地址需要去重时，
在对应的 `start` 项上配置 `dedup`；未配置的入口不会自动去重。

`start` 中可以配置完整 Request：

```yaml
spider:
  start:
    - node: index
      url: "https://example.com/api/list"
      method: POST
      download_mode: http
      timeout: 30000
      max_body_bytes: 8388608
      # 失败后最多重新入队两次，不含首次执行。
      requeue_limit: 2
      headers:
        Accept: application/json
        Content-Type: application/json
      cookies:
        region: cn
      body:
        kind: json
        data:
          page: 1
      vals:
        page: 1
```

## 5. Graph 节点

```yaml
graph:
  nodes:
    index:
      # 当前节点的说明文字，可选。
      label: 首页

      # 当前节点自己的域名限制，可选。
      allowed_domains:
        - example.com

      # 从当前 Response 提取字段。
      fields: {}

      # 根据字段计算派生值。
      binds: {}

      # 当前节点产出的 Item Middleware。
      middlewares: []
```

节点名称由用户决定，例如 `index`、`list`、`detail`。起始 Request 和 Request edge 的 `node` 必须引用已有节点。

## 6. Fields 字段提取

把同一字段的选择器按优先级写进 `selectors` 列表，只有一个选择器时也使用列表。
字段的 `kind` 表示媒体处理类型；每个选择器的 `kind` 指定如何读取数据，`expr` 是对应的表达式。

### 6.1 CSS 与 XPath

```yaml
fields:
  title:
    # 所有提取规则都未匹配时使用空字符串。
    default: ""
    selectors:
      - kind: css
        expr: "h1.title::text"

  cover:
    # 将选中的图片地址规范化为媒体对象。
    kind: image
    selectors:
      - kind: css
        expr: "img.cover::attr(src)"
```

CSS 表达式支持：

```yaml
# 提取文本。
expr: "h1::text"

# 提取属性。
expr: "a.detail::attr(href)"

# 不加输出后缀时保留节点对象。
expr: "article.content"
```

CSS Healing 需要显式开启：

```yaml
fields:
  title:
    selectors:
      - kind: css
        expr: "h1.title::text"
        args:
          healing:
            # 取值范围为 0.0 到 1.0。
            min: 0.8
```

**XPath**

同一节点内的 CSS 和 XPath 共用一份 HTML。以下示例在东财基金基本概况页取每行的第一个
`td` 和基金经理链接。`td[1]` 按父元素分别取第一列，`(//td)[1]` 只取整页第一个单元格。

```yaml
fields:
  values:
    # 单行也保留为数组。
    default: []
    selectors:
      - kind: xpath
        expr: "//table[contains(@class,'info')]//tr/td[1]"
  manager_url:
    selectors:
      - kind: xpath
        expr: "//th[normalize-space(.)='基金经理人']/following-sibling::td[1]/a/@href"
```

选中元素时返回包含后代的文本，`/text()` 只选直接文本节点，`/@href` 只选实际存在的属性。
逐行提取时，先用 CSS 选取 `tr`，在边上设置 `each`，再用 `from: $item` 查询当前行内的单元格。
没有可用结果时继续尝试下一个选择器。`count(...)` 返回数字，`boolean(...)` 返回布尔值，
`0` 和 `false` 都是有效结果。Healing 只适用于 CSS。

### 6.2 Regex

```yaml
fields:
  article_id:
    selectors:
      - kind: regex
        # 优先返回第一个捕获组。
        expr: "article_id=(\\w+)"
```

### 6.3 JSONPath

先用 JSONPath 取出列表，再在边上用 `each` 指定要遍历的字段。`$item` 表示当前行。
例如，下面的响应包含两条基金记录和三个页面标签：

```json
{
  "data": {
    "items": [
      {"code": "001", "title": "基金A", "url": "/fund/001"},
      {"code": "002", "url": "/fund/002"}
    ],
    "tags": ["股票", "债券", "指数"]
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
          # 只查询当前行，缺少标题时保留空字符串。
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
          # 每条请求都携带完整的标签数组。
          tags: {from: $fields.tags}
```

这条边生成两条详情请求。第一条的 `code` 为 `"001"`、`title` 为 `"基金A"`，
第二条的 `code` 为 `"002"`、`title` 为 `""`。两条请求都收到全部三个标签。
只有 `each` 指定的列表决定遍历次数。`request.vals` 中的其他数组按原值传递，
不按行号拆分，也不要求与列表等长。`request.url` 每行只接收一个地址，`null` 或空白字符串会跳过该行。

以[东财行情接口](https://push2.eastmoney.com/api/qt/ulist/get?fltt=2&secids=1.601398,1.600036,1.600030,1.601318,0.300059,1.600705&fields=f12,f14&np=1&pn=1&pz=6)为例，`secids` 指定六只证券，
`pn=1&pz=6` 取第一页的六条记录，`fields=f12,f14` 只请求代码和名称。
用 `$.data.diff[*]` 提取每条记录，或用 `$.data.diff[*].f12` 只提取代码。

在仓库根目录运行在线测试，查看实际返回的代码和名称：

```bash
cargo test --test json_selector -- --ignored --nocapture
```

### 6.4 多个选择器按顺序回退

```yaml
fields:
  title:
    default: ""
    selectors:
      # 第一个选择器有非空结果时停止。
      - kind: css
        expr: "h1.title::text"

      # 第一个结果为空时尝试第二个选择器。
      - kind: css
        expr: "meta[property='og:title']::attr(content)"
```

所有选择器都未匹配时使用 `default`；省略时结果为 `null`。选择器执行异常（例如响应正文不是合法 JSON）仍会报错，不使用默认值掩盖错误：

```yaml
fields:
  summary:
    default: ""
    selectors:
      - kind: css
        expr: ".summary::text"
```

不写 `from` 时，选择器读取当前 Response。在 CSS、XPath、regex、JSON 和 AI 选择器中，
用 `from: $fields.名称` 读取本节点的其他字段，或用 `from: $item`、`from: $item.路径` 读取当前行。
输入数组整体传递，不会隐式循环。CSS 和 XPath 可直接查询选中的 HTML 元素。
`kind: json` 不写 `from` 时解析响应正文；写了 `from` 则直接在传入的值上查询，不再解码字符串。
例如 `{kind: json, from: $item.code, expr: "$"}` 对编号 `"001234"` 保留前导零。`"false"` 仍是字符串，
`false` 仍是布尔值。若字符串包含一段 JSON 文本，请在业务代码中解析。
正则和 AI 读取文本，对象和数组按 JSON 序列化。

只有直接或间接引用 `$item` 的字段和绑定按行计算，其他值在页面内共享。缺少输入或未命中时
按顺序继续尝试下一条选择器，全部未命中才用 `default`。无效引用和循环依赖在加载时拒绝，包括备用选择器。

### 6.5 AI 选择器

启用 `ai` 并通过 `.with_ai(openai)` 注入提供方。以下示例中，标题和作者优先用 CSS。
如果两者都命中，不请求模型；任一未命中才计算 `article`，同一次解析内共享成功的结果。
AI 选择器报错时使用 `error_selector`；整次解析重试时不复用上一次的结果。
这里的 `article` 只作为其他选择器的输入。如果给 AI 指定 `from: $item.text`，则按需在每行内共享结果。

```yaml
fields:
  article:
    selectors:
      - kind: ai
        expr: '提取标题和作者，返回 {"title":"...","author":"..."}'
  title:
    selectors:
      - {kind: css, expr: "h1::text"}
      - {kind: json, from: $fields.article, expr: "$.title"}
  author:
    selectors:
      - {kind: css, expr: ".author::text"}
      - {kind: json, from: $fields.article, expr: "$.author"}
```

## 7. Binds 派生字段

同一节点的 `binds` 按引用关系计算，与书写顺序无关。例如 `page_url` 引用
`$binds.page` 时，即使 `page_url` 写在前面，也会先计算 `page`。同一条 pipeline 的
`transforms` 仍按列表顺序执行。引用不存在的字段或循环引用会在加载配置时报错。

### 7.1 Pipeline

```yaml
binds:
  detail_urls:
    # 从 fields 取值，再按顺序执行转换。
    kind: pipeline
    from: "$fields.detail_links"
    transforms:
      - kind: url_join
        base_url: "$response.url"
      - kind: url_normalize
```

支持的常用 transform：

- `trim`
- `normalize_space`
- `lowercase`
- `uppercase`
- `url_join`
- `url_normalize`
- `add`：整数加法

页码或偏移量可以通过 `vals` 传递：

```yaml
binds:
  page:
    # 读取当前 Request 的 page。
    kind: pipeline
    from: "$vals.page"
    transforms:
      # 计算下一页。
      - kind: add
        value: 1
```

### 7.2 Template

```yaml
binds:
  detail_url:
    # 模板变量必须在 vars 中声明。
    kind: template
    template: "https://example.com/detail/{id}"
    vars:
      id:
        from: "$item.article_id"
```

在使用该绑定的边上配置 `each: $fields.rows`，用 `$item.article_id` 读取当前行的编号。
模板一次只渲染一个值，变量不能是数组或对象。多行请求和 Item 都由边上的 `each` 逐行生成。
当 `$binds.detail_url` 用于 `request.url` 时，模板变量为 `null`、空字符串或纯空白就跳过本行。
`0` 和 `false` 是有效值。普通文本模板仍保留空字符串。

## 8. Edges 下一跳

### 8.1 同一行生成详情请求和 Item

接口返回 `{"rows":[{"code":"001","title":"基金A","price":123.45,"enabled":true},{"code":"002","price":0.0,"enabled":false},{"code":"003","name":"基金C","price":3.0,"enabled":true}],"next":"/page2"}` 时，
下面的配置输出三条 Item。第二条保留 `"title":""`。只有第一、三行生成详情请求，下一页只生成一次。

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

`each` 放在边上，Request 和 Item 写法相同。先展开再逐行判断 `when`。多条边使用同一
`each` 时，共享本行的字段和绑定。不写 `each` 时对整个页面执行一次，不能引用行级值。
`request.url` 每次只接受一个地址或空值，不接受数组。`request.vals` 中的数组按完整值传递。

每条边先按需计算 `when` 用到的字段和绑定，条件成立才计算该边的输出。`all` 遇到假值、
`any` 遇到真值就停止判断。上例中基金 B 的 `enabled` 为 `false`，不生成详情链接，
也不执行仅供该详情请求使用的 AI 选择器。列表 Item 仍保存基金 B，分页边仍按页面执行。
同一次解析中，多条边共享同一行已计算的值。条件依赖的选择器报错时按 `error_selector` 处理，不当作条件不成立。

下一跳先继承 `Response.vals`，再应用 `edge.request.vals`。例如 `before_parse` 将 `page` 从 1
改为 2，当前节点的 `when`、`binds` 和 Item 映射用 `$vals.page` 读到 2。如果下一跳设置
`vals: {page: 3}`，它的请求模板 `{vals.page}` 读到 3，当前节点和其他分支仍然读到 2。

`each` 按原始位置写入子请求的 `vals.idx`，从 1 开始，过滤不重排。单行也有 `idx=1`。
直接遍历地址列表时用 `each: $binds.post_urls` 配合 `url: {from: $item}`。
分页边不写 `each`，不会生成新行号。

请求头、Cookie 和请求体中的业务变量必须写明来源。起始请求用 `{vals.code}`；
后续请求还可以用 `{fields.code}` 或 `{binds.code}` 读取当前作用域的字段或绑定结果。
只有 `{idx}` 和 `{topic}` 可以省略前缀，始终读取当前 Request 的 `vals`。
`binds.template` 使用自己在 `vars` 中声明的局部变量。

例如，将上面的详情边替换为 POST 请求，使用当前行的基金编号：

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

提取 HTML 列表时，先选择整行元素（如 `tr`），再用 `from: $item` 配合 CSS 或 XPath
读取本行的单元格。可参考 [东财每日任务](../examples/rules-eastmoney-funds-daily.yaml)、
[历史净值](../examples/rules-eastmoney-funds-history.yaml) 和 [X 多账号](../examples/rules-x-profile.yaml)。

东财每日任务默认不对概况、持仓和行业详情去重，同一地址每天都能重新采集。
若同一天重跑需要去重，派发时将业务日期（`YYYY-MM-DD`）写入 `message.snapshot.params["business_date"]`，
并在这三条边的 `request` 下分别配置以下中间件。子请求会继承业务日期。同日同地址只采集一次，
换日后可重新入队。业务日期由派发方指定，不使用基金净值的更新日期。

```yaml
middlewares:
  - name: dedup
    hook: before_scheduler
    args: {key: ["$vals.business_date", "$request.url"], ttl: -1}
```

生成后续 Request 时，空链接和 `mailto:`、`tel:`、`javascript:`、`data:` 等非 HTTP(S) 链接
只跳过对应行，不改变提取结果或同页 Item。例如 `[{"url":"/detail/1"},{"url":"mailto:editor@example.com"},{"url":"/detail/3"}]`
按 `$item.url` 生成两条请求，`idx` 分别是 1、3，`vals` 也取第 1、3 行。相对链接按页面最终地址解析。

只跟进特定地址时，在 `spider.start[*]` 或 `graph.edges[*].request` 的 `url` 旁配置
`allow_url_pattern`。例如，列表页只跟进数字编号的详情页和指定的文章页：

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

省略或填 `[]` 表示不限制。正则只作用于当前入口或这一条 Edge，不传给下一跳。
在去重前逐条匹配补全后的完整 URL，包括查询参数和 fragment。任意一条命中就放行，
未命中不入队、不重试，原始行号和字段对应关系不变。列表中的空字符串、纯空白和
无效正则会在加载配置时报错，错误中包含对应的下标。
起始链接和后续链接每被过滤一条，目标节点的 `total` 和 `filter` 各加 1。
即使起始链接全部被过滤，也可以在该 Trace 下查到统计。放行的链接不会在入队时提前计数。
例如 `/detail/42.html?page=1` 不匹配第一条；如需忽略参数和 fragment，可把末尾的
`\.html$` 改为 `\.html(?:[?#].*)?$`。YAML 单引号会保留正则中的反斜杠。

### 8.2 条件 Edge

```yaml
edges:
  - from: list
    kind: request
    when:
      # 只有 has_more 为 true 时才生成下一条 Request。
      from: "$fields.has_more"
      op: eq
      value: true
    request:
      node: list
      url:
        from: "$binds.next_url"
```

支持的 `when.op`：

- `present`
- `absent`
- `eq`
- `ne`
- `gt`
- `gte`
- `lt`
- `lte`

缺少运行期值时条件不成立。`false` 和 `0` 仍然属于存在值。

### 8.3 分页

分页不需要单独的 `pagination` 配置。通常使用当前节点指向自己的 Request edge：

```yaml
spider:
  name: paged_list
  start:
    - node: list
      url: "https://example.com/list?page=1"
      vals:
        # 当前 Request 的页码。
        page: 1

graph:
  nodes:
    list:
      fields:
        has_more:
          selectors:
            - kind: json
              expr: "$.has_more"
      binds:
        page:
          kind: pipeline
          from: "$vals.page"
          transforms:
            - kind: add
              value: 1
        page_url:
          kind: template
          template: "https://example.com/list?page={page}"
          vars:
            page:
              from: "$binds.page"
  edges:
    - from: list
      kind: request
      when:
        # 没有更多数据时正常停止。
        from: "$fields.has_more"
        op: eq
        value: true
      request:
        # 自环表示下一页仍然使用 list 节点。
        node: list
        url:
          from: "$binds.page_url"
        vals:
          # 下一条 Request 继续使用 page 这个名字。
          page:
            from: "$binds.page"
```

如果响应直接返回下一页 URL：

```yaml
fields:
  next_url:
    selectors:
      - kind: json
        expr: "$.next"

edges:
  - from: list
    kind: request
    when:
      from: "$fields.next_url"
      op: present
    request:
      node: list
      url:
        from: "$fields.next_url"
```

如果 HTML 页面通过 CSS 选择器提供下一页链接，HTTP 和 Browser 都使用同一套字段与 Request
edge 规则。HTTP 不需要执行滚动，只需提取链接并生成下一条 Request：

```yaml
graph:
  nodes:
    list:
      fields:
        next_href:
          selectors:
            - kind: css
              expr: "a.next::attr(href)"
  edges:
    - from: list
      kind: request
      when:
        from: "$fields.next_href"
        op: present
      request:
        node: list
        url:
          from: "$fields.next_href"
```

`scroll` 只用于 Browser 页面滚动。接口分页、下一页链接和页码分页仍然通过字段、绑定、
条件和 Request edge 完成。

## 9. Item Schema

`item.schema` 描述最终 Item 的字段类型和校验规则：

```yaml
item:
  schema:
    fields:
      title:
        type: string
        rules:
          - required
          - min: 1

      url:
        type: string
        rules:
          - required
          - url

      images:
        type: array
```

`node.fields.<name>.kind` 和 `item.schema.fields.<name>.type` 是两个维度：

- `kind` 表示爬虫如何处理字段：`text`、`image`、`video`、`audio`
- `type` 表示字段数据类型，例如 `string`、`array`

把 Item 的必填、长度和格式规则写在 `item.schema.fields.<字段名>.rules`。
内置 `before_item.validate` 默认执行 Schema 校验，不接受校验参数。要跳过该步骤，
在节点的 `middlewares` 中配置 `{name: validate, hook: before_item, skip: true}`。
Rust 代码直接产生的 Item 如果没有 Schema，内置校验直接放行；业务校验可用自定义
`before_item` 中间件实现。仅在字段有值时才执行某条边，使用该边的 `when` 和 `present`。

同一 Engine 内，不同任务和 Trace 使用相同的 `item.schema` 时会自动复用校验器，无需配置。
缓存最多保留最近使用的 256 份规则。已生成的 Item 仍按原规则校验；规则被淘汰后，
下次用到时会自动重新准备。

使用 `each` 时，默认按行校验。例如 `title` 声明了 `required`，三行中有一行缺少标题，
这行计入 `items.validate`，另外两行仍可提交。`item::Map` 和自定义 Rust Item 都适用。

自定义 Rust Item 的字段名和类型要与 `item.schema` 对齐。Schema 接受该行但 Rust 无法构造
Item 时，当前 Request 报错。跳过全部 `before_item.validate` 实例不会跳过 Rust 类型检查。

## 10. 媒体字段

媒体字段仍然按照普通字段提取，只需要声明媒体类型：

```yaml
graph:
  nodes:
    detail:
      fields:
        images:
          # 图片字段使用 image。
          kind: image
          # true 表示在 Item 阶段下载附件。
          download: true
          selectors:
            - kind: css
              expr: "img.cover::attr(src)"

item:
  schema:
    fields:
      images:
        # 图片、视频、音频统一以数组保存。
        type: array
```

媒体对象包含：

```json
{
  "name": "",
  "url": "https://cdn.example.com/image.jpg",
  "src": "https://origin.example.com/image.jpg",
  "width": 0,
  "height": 0,
  "size": 0,
  "ext": "jpg",
  "alt": ""
}
```

默认只保存媒体信息。按任务来源选择附件配置：

- 代码模式创建 Trace 时，`engine::Engine` 和 `worker::Engine` 都可以用
  `.with_attachment_config(config)` 设置附件策略，参数类型为 `item::attachment::Config`。
- `.with_rules(...)` 和 `.with_load(...)` 只读取任务 DSL 的 `spider.attachment`。
  下载时同时设置 `spider.attachment.enabled: true` 和字段的 `download: true`。
  即使 DSL 省略了附件配置，混用 `.with_attachment_config(...)` 也会在启动时报错。

两种模式都可以用 `.with_attachment_downloader(...)` 指定下载器。每次处理一个 Item 的
全部附件默认超时 60 秒，每个附件的大小上限为 64 MiB。

`before_item.download` 默认挂载且只有一个实例，不接受 `key`。可在节点的 `middlewares`
中设置 `{name: download, hook: before_item, order: 125}` 调整顺序。要下载多个字段，
分别设置字段的 `download: true` 即可。附件重试次数和退避由 `spider.attachment.retry` 控制。

用 `.with_middleware("download", ...)` 控制下载前的处理。`before_item` 返回
`Next::Continue(item)` 时按附件配置下载，返回 `Next::Skip` 时过滤整个 Item。
只想跳过下载并保留 Item 时，在该 Item 的 `download` 中间件上设置 `skip: true`。

自定义下载器时，从 `halo::harbor::item::attachment` 导入 `AttachmentDownloader` 和
`Config`，在 `#[async_trait]` 标注的实现中编写
`async fn download(&self, item: &dyn Item, config: &Config) -> Result<item::Values, item::Error>`。

读取 `item.state().download_fields()` 选中的媒体字段，按传入的 `timeout`（毫秒）和
`max_body_bytes`（字节）限制下载。只返回这些字段的媒体数组，数量和顺序与输入一致。
每个对象必须填写实际字节数 `size`，可更新 `url`，省略 `src` 或保留其原值。例如，
只有一张封面图时可以返回 `{"cover":[{"url":"data/media/cover.jpg","size":1024}]}`。

框架按位置合并媒体信息，全部通过校验后才一次性写回。失败按 `spider.attachment.retry`
使用原始 Item 重试。次数耗尽后记录错误，保留原媒体信息，继续提交 Item。

## 11. Middleware

自定义中间件只需实现用到的钩子。`order` 仍为同步方法。下面的实现给请求加上语言偏好：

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
        // 只修改挂载了此钩子的请求。
        let request = request.with_header("Accept-Language", "zh-CN")
            .map_err(|err| Error::Message(err.to_string()))?;
        Ok(Next::Continue(request))
    }
}

// 在 Worker 启动前注册实现。
let engine = worker::Engine::new(worker::Config::default())
    .with_middleware("language", Language);
```

静态 Rules 和动态 Load 都会在创建 Trace 前检查生效的中间件。只需在执行任务的
Worker 上注册自定义实现；已跳过的实例不需要注册。下面的配置可交给上述 Worker 的 `Load`：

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

`Next::Continue(request)` 将请求交给后续处理，`Next::Skip` 跳过当前请求。

用 `.with_spider_middleware(spec)` 挂载爬虫生命周期回调。`hook` 只能指定
`before_spider` 或 `after_spider`，省略时两者都执行。其他值会在启动时报错。
代码中可以用 `Spec::new("dedup").skip()` 跳过当前中间件实例；不调用 `skip()` 就是启用。

Middleware 配置在具体对象上：

```yaml
middlewares:
  - hook: before_scheduler
    name: dedup
    key: detail_url
    args:
      key:
        - "$request.url"
      ttl: 604800000
```

字段说明：

- `hook`：使用哪个生命周期阶段
- `name`：Middleware 名称
- `key`：当前 Middleware 实例名称
- `order`：可选执行顺序
- `skip`：`true` 表示跳过；省略表示启用
- `args`：当前 Middleware 的参数

Request Middleware 放在 `spider.start[*]` 或 `edge.request`：

```yaml
request:
  node: detail
  url:
    from: "$binds.detail_url"
  middlewares:
    - hook: before_scheduler
      name: dedup
      key: detail_url
      args:
        key: ["$request.url"]
        ttl: 604800000
```

Item Middleware 放在节点的 `middlewares` 下。启用 Item 去重时，写明 `hook: before_item`，
并用 `$item.字段名` 指定去重字段。`rate_limit` 和按 `$request.url` 去重只能配置在 Request 上。

```yaml
graph:
  nodes:
    detail:
      middlewares:
        - hook: before_item
          name: download
          skip: true
```

常用内置 Middleware：

```yaml
# 重试。
- hook: error_download
  name: retry
  key: default
  args:
    count: 3
    backoff: [1000, 3000, 5000]

# 自适应限速。省略 adaptive 和 min_qps 时按固定 qps 放行。
- hook: before_download
  name: rate_limit
  key: api
  args:
    group: example_api
    qps: 10
    adaptive: true
    min_qps: 2

# 请求去重。
- hook: before_scheduler
  name: dedup
  key: request_url
  args:
    key: ["$request.url"]
    ttl: 604800000
```

`rate_limit` 不写 `group` 时按请求 URL 的主机名分组。默认使用当前 Worker 的 Memory。
要跨 Worker 共享限速，在各 Worker 上注册同一个 Redis 实例地址：

```rust
use halo_harbor_contrib::middleware::rate_limit::Redis;

// 同一 Redis 中同名分组共享速率和暂停时间，不按任务或 Worker 隔离。
let engine = engine.with_middleware("rate_limit", Redis::new("redis://127.0.0.1:6379")?);
```

同一活跃分组使用相同配置。只有 `adaptive: true` 才允许设置 `min_qps`，其取值须大于 0
且不超过 `qps`，省略时为 `qps` 的 10%。上例的速率变化如下：

- 每轮首次收到 429，速率减半：`10 → 5 → 2.5 → 2`。同一轮其他 429 不重复降速。
  到达下限后再次限流仍开启新一轮，重置恢复计时和成功次数。
- 429 或 503 携带有效的 `Retry-After` 时，整组暂停到最晚截止时间；503 不降速。
  其他状态和网络超时不触发降速。已发出的请求正常结束，等待中的请求放行前重新检查。
- 从上次调速或暂停结束起，至少经过 10 秒且新放行的请求至少有 3 次 HTTP 2xx/3xx
  响应时，增加配置 `qps` 的 10%（上例每次增加 1），不超过上限。每次恢复后重新计时计数。
  旧轮次的成功响应不计入恢复。活跃组不会靠空等提速；分组空闲回收后按新组初始化。
- `retry` 只决定当前请求是否重试。每次重试重新通过限速，等待放行不消耗重试次数。

上面 `dedup` 示例使用内存去重，指纹保留 7 天。RedisBloom 不支持单条指纹过期，使用时将 `ttl` 改为
`-1`（永久）。代码模式下 `.with_dedup(["$request.url"], None)` 使用不带实例 `key` 的永久规则。
两种实现都可用 `ttl: 0` 或 `dont_filter: true` 跳过请求去重。

按 `$request.url` 去重时，默认规范化只影响指纹，不改写请求地址。HTTP 忽略 `#` 及其后面的内容，
Browser 保留这部分。例如 `/fundranking.html#ddesc` 和 `/fundranking.html#dasc` 在 HTTP 模式下
视为同一地址，在 Browser 模式下视为两个地址。设置 `args.normalize.enabled: false` 后，
两种模式都按原始 URL 去重。

同一任务、同一节点内，Request 和 Item 分开去重。同一规则跨 Trace 生效。
在同一个 hook 挂载多条 `dedup` 时，给每条规则设置不同的实例 `key`，用 `args.key`
按顺序列出参与去重的字段路径。实例 `key`、字段路径或顺序不同，去重记录就不共用。
例如分别按 `$item.title` 和 `$item.code` 去重，标题 `A` 不会拦截编号 `A`。

对配置了去重的请求，`before_scheduler` 查询已有指纹，同一批中只保留首条通过全部中间件的相同请求。
Rules 初始请求在 `Scheduler::init` 成功后写入指纹，`Tx::request` 提交的请求在 `Scheduler::push`
成功后写入。跳过请求或写入队列失败时不记指纹，后续仍可提交相同 URL。

同一父 Request 本次执行中，`error_parse` 重试时，已成功入队的相同子请求不再进入
`before_scheduler`。未入队的子请求可以重试，同一条输出只统计最终结果：
多次被跳过只计一次 `total` 和最后一次的 `filter`、`validate` 或 `dedup`；
若随后成功入队，先前的跳过不计数。比如两条相同链接中一条入队、一条被去重，
父请求重试后结果不变，详情抓取成功时仍是 `total=2、done=1、dedup=1`。
同一次解析或其他页面产生的重复 URL 仍按去重规则处理。重新领取父请求后不沿用此次提交记录。
手动指定相同 ID 但修改了请求内容时，仍由 Scheduler 检查冲突。

Item 在 `before_item` 查询指纹，同批只保留首条通过所有中间件的记录。
`Store::submit` 成功后才写入指纹。校验跳过、提交失败时不记指纹，修正后仍可提交。
同一父请求内解析重试时，只有 Store 已成功写入的 Item ID 会被跳过。
即使同批其他记录已写入，被过滤的记录仍可在重试时修正并用原 ID 提交。

并发批次可能同时通过去重。入队或存储成功后写指纹失败只记录警告，不重复提交。
RedisBloom 仍有误判概率。

## 12. HTTP 和 Browser

### 12.1 HTTP

HTTP 是默认抓取模式。未指定 `User-Agent` 时，每次抓取自动生成一个带版本和随机后缀的
Harbor UA，不写入快照。同源重定向沿用本次 UA；跨源时不转发自定义 UA，改用自动生成的值。
要固定 UA，在 `headers` 中设置 `User-Agent`。HTTP 不能配置 `wait_selector`、`scroll` 或 `block_resources`。

```yaml
spider:
  start:
    - node: index
      url: "https://example.com"
      download_mode: http
      method: GET
      timeout: 30000
```

### 12.2 Browser

Browser 适合需要 JavaScript 渲染的页面，只支持不带 `body` 的 GET 导航：

```yaml
spider:
  start:
    - node: index
      url: "https://example.com"
      download_mode: browser
      method: GET
      timeout: 60000
      wait_selector: "main.content"
```

Browser 支持 GET 页面导航、渲染后的 DOM、Cookie Session 复用、CSS 等待和页面滚动。
对高度不变、内容轮换的列表，在 `spider.start` 或 `graph.edges[].request` 的 `scroll.key`
中指定目标节点的业务标识，例如文章链接：

```yaml
spider:
  name: article_list
  start:
    - node: list
      url: "https://example.com/list"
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

首屏渲染完成后产出第一份完整 DOM。之后每次滚动等待 `wait_ms` 再产出当前完整 DOM。
当前响应处理完再滚动，最后一轮也会解析。
`max_rounds` 不含首屏，示例最多解析 11 次，只结算一个 Request。`timeout` 限制整次抓取，
`max_body_bytes` 分别限制每份 DOM。`preview(request)` 仅返回最后检查的一轮结果。

- 配置 `key`：可引用当前节点的 `$fields.名称` 或 `$binds.名称`，取单个标识或标识数组。
  忽略 null 和空白字符串，不接受对象或嵌套数组。首屏建立基准，之后连续 `stable_rounds`
  轮没有新增标识就停止。发现新标识会清零计数；本次抓取中旧标识消失后再出现不算新增。
- 省略 `key`：连续 `stable_rounds` 轮页面高度不增长就停止。省略 `scroll` 时只产出一条响应。
- 滚动判断不会过滤数据。要避免重复提交，请给详情 Request 配置 `before_scheduler.dedup`，
  或给直接产出 Item 的节点配置 `before_item.dedup`。完整示例见 `examples/rules-x-profile.yaml`。

HTTP 不能配置 `scroll`。Rust 代码模式使用高度判断。自定义 `Download` 时，`fetch` 返回
`impl Stream<Item = Result<Response, downloader::Error>> + Send`；单响应可用
`futures_util::stream::once(async move { ... })`。直接消费流时按需获取下一条，提前停止时释放流。

在 `spider.start` 或 `graph.edges[].request` 中设置 `block_resources`，只影响这一条 Browser
请求的页面加载和滚动，不影响登录步骤、后续请求或 Item 附件下载。不配置时不屏蔽任何资源。
可选 `image`（图片）、`font`（字体）、`media`（音视频）和 `stylesheet`（样式表）。
按浏览器识别的类型判断，不按文件后缀判断。主文档、脚本、XHR 和 Fetch 不受此配置影响。
主动屏蔽资源不触发重试；依赖页面高度或懒加载时，先确认屏蔽后滚动和等待条件仍能满足。

```rust
use halo::harbor::net::{Mode, Request, Resource};

// 只屏蔽本页的图片和字体。
let request = Request::new("https://example.com/list")?
    .with_mode(Mode::Browser)
    .with_block_resources([Resource::Image, Resource::Font]);
```

登录 Cookie 默认保存在内存。多个 Worker 需要共享登录状态时，可为 Browser 注入 Redis：

```rust
use halo::harbor::downloader::browser::Browser;
use halo::harbor::net::Mode;
use halo_harbor_contrib::browser::RedisCookieStore;

// 允许两种抓取模式，只有 Browser 按登录标识和站点复用 Cookie。
let store = RedisCookieStore::new("redis://127.0.0.1:6379")?;
let browser = Browser::new().with_cookie_store(store);
let downloader = halo::harbor::downloader::Downloader::new().with_browser(browser);
let scheduler = halo::harbor::Memory::new().with_modes([Mode::Http, Mode::Browser])?;
let engine = worker::Engine::new(worker::Config::default())
    .with_scheduler(scheduler)
    .with_downloader(downloader);
```

自定义 `CookieStore` 时直接实现 `async fn load` 和 `async fn save`，不加
`#[async_trait]`。同样，`Scheduler`、`Init`、`Download`、`Store`、`Spider` 的异步方法使用原生写法。

## 13. Item 输出目录

默认使用 JSONL Store：

```rust
use halo::harbor::{engine, item};

// 修改 Item 输出根目录。
let store = item::Jsonl::with_dir("./crawler-data");

// 将 Store 装配到 Engine。
let mut engine = engine::Engine::new()
    .with_spider(ExampleSpider::new())
    .with_store(store)
    .build();

// 启动爬虫。
engine.start().await?;
```

输出文件位于：

```text
./crawler-data/data/items/output/<task_id>/<yyyy-mm-dd-HH>.jsonl
```

如果要把 Item 写入 Redis 队列，可以替换 Store：

```rust
use halo_harbor_contrib::store::redis::Redis;
use halo::harbor::engine;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 实际 Redis Key 由 namespace 和 Payload.vals["topic"] 组合得到。
    let store = Redis::new("redis://127.0.0.1:6379")?.with_namespace("output")?;

    let mut engine = engine::Engine::new()
        .with_spider(ExampleSpider::new())
        .with_store(store)
        .build();

    engine.start().await?;
    Ok(())
}
```

Redis Store 默认使用 `output`，Redis Scheduler 默认使用 `crawler`。同库部署时为两者
设置不同的命名空间，并单独指定 Load 队列。例如 `topic: traces` 的结果写到
`output:traces`，不会占用调度器的 `crawler:traces` 或配置队列 `harbor:task-config`。

Redis Store 会根据 `Payload.vals["topic"]` 写入 `<namespace>:<topic>`，生产端使用 `RPUSH`，
业务端使用 `BLPOP` 按先进先出顺序读取；Request 调度仍由 Scheduler 负责。

## 14. 选择 Scheduler

默认使用内存 Scheduler：

```rust
// 不配置 Scheduler 时，Engine 使用内存 Scheduler。
let engine = halo::harbor::engine::Engine::new()
    .with_spider(ExampleSpider::new())
    .build();
```

Redis、MySQL 和 PostgreSQL Scheduler 在代码模式下只消费已初始化的 Request，不会自动
调用 `start_urls`。下面的消费者在队列为空时会等待。使用 Rules 任务时，常驻 Worker 通过
`worker::Engine::new(config).with_load(load)` 读取动态配置；固定 DSL 则用核心
`halo::harbor::engine::Engine::new().with_rules(rules)` 初始化。

```rust
use halo_harbor_contrib::scheduler::redis::Redis;
use halo::harbor::{engine, net};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 创建 Redis Scheduler。
    let scheduler = Redis::new("redis://127.0.0.1:6379")?
        .with_namespace("harbor")?
        .with_worker_id("worker-01")?
        .with_worker_host("crawler-01")?
        .with_worker_version("0.1.0")?
        .with_modes([net::Mode::Http])?;

    // 只替换 Scheduler，Spider 代码不变。
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_spider(ExampleSpider::new())
        .build();

    engine.start().await?;
    Ok(())
}
```

MySQL 和 PostgreSQL 可以在同一数据库内按解析能力分队列。给 `halo_harbor_contrib`
启用对应的 `mysql` 或 `postgres` feature，执行对应的建表脚本，然后选择一种调度器传给
`.with_scheduler(scheduler)`。每个进程使用独立的 Worker ID，并设置主机名和版本。

MySQL：[建表脚本](../contrib/sql/mysql/schema.sql)，`mysql_url` 为数据库连接地址。

```rust
use halo_harbor_contrib::scheduler::mysql::MySql;

let scheduler = MySql::new(mysql_url)?
    .with_namespace("rules")?
    .with_worker_id("rules-01")?
    .with_worker_host("crawler-01")?
    .with_worker_version(env!("CARGO_PKG_VERSION"))?;
```

PostgreSQL：[建表脚本](../contrib/sql/postgres/schema.sql)，`postgres_url` 为数据库连接地址。

```rust
use halo_harbor_contrib::scheduler::postgres::Postgres;

let scheduler = Postgres::new(postgres_url)?
    .with_namespace("rules")?
    .with_worker_id("rules-02")?
    .with_worker_host("crawler-02")?
    .with_worker_version(env!("CARGO_PKG_VERSION"))?;
```

- `namespace` 默认值为 `crawler`，不能全为空白、包含控制字符或超过 128 字节。
  首次启动前设置，可用 `scheduler.namespace()` 查看。
- 例如 Rules 组用配置队列 `harbor:tasks:rules` 和请求队列 `rules`，自定义解析组用
  `harbor:tasks:news` 和 `news`。配置队列由 `Load` 单独指定，Item 的 `topic` 不变。
- SQL 只有 `requests` 和 `queues` 按队列区分。Worker、Trace、Request 的 ID 各自在全库唯一。
  重试、释放和离线回收保留原队列。换队列不能绕过同 ID Worker 上线前的回收检查。
- SQL 根据 `completions.state = 3` 排除已经失败过的 Worker。未确认就离线不会增加失败记录；
  已确认后离线回收，会记录本次失败并交给其他 Worker。

### 自定义 Scheduler

在代码模式、静态 Rules 或带 `Load` 的 Worker 中，用 `.with_scheduler(queue)` 注入调度器。
类型必须满足 `Scheduler + Init + Send + Sync + 'static`。直接实现
[`Scheduler`](../src/scheduler/contract.rs) 和 [`Init`](../src/scheduler/init.rs)，
异步方法直接写 `async fn`，不加 `#[async_trait]`，返回的 Future 必须是 `Send`。
调度器只管理 Trace 和 Request。任务配置由 `Load` 读取，Item 由 `Store` 保存。

**必须实现的 12 个方法**

下表省略 `&self`。异步方法成功时返回表中的结果，无返回值时为 `()`；
失败返回 `scheduler::Error`，不要把存储错误当作空队列。

| 方法 | 调用时机和约束 |
| --- | --- |
| `open(concurrency)` | 启动时初始化资源。参数是执行并发数，不是单次领取条数。 |
| `Init::init(trace_id, snapshot, requests)` | 校验请求所属任务和 Trace。将快照、首批请求和 `snapshot.initial_stats()` 返回的起始统计原子保存。统计含 URL 规则过滤和 `before_scheduler` 跳过的过滤、去重及校验。序列化前读取，空批次也要保存，每个 Trace 只计一次。 |
| `push(payload)` | 只写入 `payload.requests`。相同 ID 和相同初始快照的重放不重复入队；任一快照冲突则整批失败。 |
| `trace(trace_id)` | 返回 `Some(snapshot)`，记录不存在才返回 `None`。 |
| `next_requests(limit)` | 按 Worker 身份和抓取模式原子领取并恢复至多 `limit` 条请求，绑定执行者和版本。无可领请求时返回空 `Vec`，Worker 继续等待。 |
| `has_pending_requests()` | 能力范围内有执行中的请求，或当前 Worker 有资格处理的排队请求（含延迟请求）时返回 `true`。仅剩排除当前 Worker 的排队请求时返回 `false`。 |
| `ack(&payload)` | Engine 接受本次领取时确认执行权，不代表抓取成功。 |
| `release(&payload)` | 主动归还执行权，允许重新领取，不消耗 `requeue_limit`。 |
| `refresh_lease(&payload)` | 仅给已确认且仍属于当前 Worker 的请求续租。无租约的实现也要提供该方法。 |
| `success(&payload)` | 成功结算当前请求，合并统计增量；重复结算不能重复计数。 |
| `failure(&payload)` | 失败结算时按剩余额度决定重新入队或最终失败，统计不重复合并。没有符合条件的 Worker 时，已重新入队的请求仍然等待。 |
| `close()` | 停机时释放资源，保留已结算结果。 |

直接调用 Scheduler 时，按操作构造 [`Payload`](../src/payload/contract.rs)。自定义后端在写入前调用对应的校验方法：

| 操作 | 构造方式 | 后端校验 |
| --- | --- | --- |
| `push` | `Payload::new().requests(requests)` | `validate_push()` |
| `ack` | `Payload::processing(&request)` | `validate_ack()` |
| `refresh_lease` | `Payload::processing(&request)` | `validate_refresh_lease()` |
| `release` | `Payload::processing(&request)` | `validate_release()` |
| `success` | `Payload::done(&request, start_time, end_time)` | `validate_success()` |
| `failure` | `Payload::failed(&request, start_time, end_time, error)` | `validate_failure()` |

`request` 使用 `next_requests` 返回的已领取请求。构造方法自动读取 `request.leased_by` 和领取版本，
无需手填 Worker ID 或修改状态。确认、续租和归还可共用同一份 `Processing` 数据，不携带执行结果。
结算时间使用毫秒时间戳，要求 `0 <= start_time <= end_time`，不携带 Request 或 Item 列表，失败时还要求非空 `error`。
后端仍须在同一次存储操作中核对请求 ID、当前 Worker 身份和领取版本，拒绝旧 Worker 改写已重新领取的请求。

**按需覆盖的 4 个方法**

| 方法 | 默认行为 | 何时覆盖 |
| --- | --- | --- |
| `Init::initializes_run()` | `false` | 不带 `Load` 的代码模式需要从本地 Spider 启动时返回 `true`。 |
| `lease()` | `None`，Engine 不续租 | 使用租约时返回 `Some(Lease)`，指定超时和续租间隔。 |
| `limit()` | 每次最多 5 条 | 自定义单次领取上限时返回当前生效的正整数；包装现有调度器时转发给它。 |
| `recover_worker(worker_id)` | 返回不支持的错误 | 支持离线回收时先确认 Worker 已离线，再回收其持有的请求并返回数量。不能仅凭租约超时回收。 |

- 代码模式下，`Memory` 返回 `true`：Engine 先用空请求列表调用 `init`，再由 Spider 通过 `push` 提交起始请求。
  Redis、MySQL、PostgreSQL 返回 `false`，只消费已经初始化的请求。
- 静态 `.with_rules(...)` 或 `.with_load(...)` 取得有效配置后，框架生成初始请求并随快照一起交给 `init`。
  不要在调度器中再次解析 DSL 或重复生成请求。
- 包装已有调度器时，未改动的方法都转发给同一实例，包括上述 4 个方法。例如只转发
  `refresh_lease` 却遗漏 `lease`，Engine 就不会按底层策略续租。底层错误要原样返回。

**完整示例：统计实际领取数**

使用第 1 节的依赖，将下面的代码放入 `src/bin/scheduler.rs`。示例使用内存队列，
只需能访问图书列表页，无须配置外部数据库。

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
    // 由 Memory 决定代码模式是否启动本轮抓取。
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

    // 底层调度器正常关闭后打印累计领取数。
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
        // 只累计实际领取的条数，不是领取上限或成功完成数。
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

    // 即使 trait 提供默认实现，也要保留底层调度器的策略。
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
        // 提取第一本书的标题。Item 交给 Store 保存，Queue 不写业务数据。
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
    // 同一 Worker 的所有操作使用同一个调度器实例。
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

运行 `cargo run --bin scheduler`。正常情况下输出 `title=...`，并在
`data/items/output/books/` 下写入一条 JSONL。等文件写入后按 Ctrl-C，
关闭时应输出 `claimed=1`。重新领取同一请求会再次计数。

## 15. 常见配置问题

- `spider.start[*].node` 必须存在于 `graph.nodes`。
- Request edge 必须配置 `request.node` 和 `request.url`。
- Item edge 不能配置 `request`。使用 `each: $fields.rows` 时，空结果跳过、单条执行一次、数组逐条执行。
  例如 CSS 提取的元素可用 `$item.text` 读取当前行文本，不必为单条结果指定 `default: []`。
  在 `each` 的 `vals` 中，用 `$item.published_by.login` 读取嵌套字段，
  用 `$item.authors[0].name` 读取首个作者，用 `$item['a.b']` 读取键名中包含点号的字段。
  每条路径最多选中一个值。通配符、切片、多选、过滤和递归搜索只能用于上游 JSON 提取，不能用于 `$item` 映射。
  内置 `item` 将同一页通过校验和去重的结果按原顺序一次提交给 Store；全部过滤时不提交。
  自定义 `Spider::item` 或 `fn: save` 仍逐行调用，提交方式由函数决定。
- 普通 Item 和 `each` 的取值规则相同。Item edge 的 `vals` 显式配置了
  `title: {from: $item.title}` 时，只取当前行的标题，不会拿页面标题补空。
  `""`、`0`、`false`、`[]` 保留原值，来源为 `null`、下标越界或字段缺失时省略该字段。没有配置映射的字段
  先取同名 `binds`，再取同名 `fields`。必填字段在 `item.schema` 中设置 `required`。
- 节点的 Item 去重键必须在 `item.schema.fields` 中声明。某行缺少去重键时不生成指纹，
  继续按 Schema 校验，不影响同页其他行。
- 媒体字段必须在 `item.schema.fields` 中声明为 `type: array`。
- `headers.Cookie` 不允许配置，Cookie 使用 `cookies`。
- `when` 使用结构化条件，不使用字符串表达式。
- `page`、`offset`、`cursor` 等都是用户字段，不是框架保留字段。
- 动态 URL 为 `null`、空字符串或纯空白时只跳过这一行。多个地址要用 `each` 展开；
  直接把数组、对象、数字或布尔值传给 `request.url` 会报错。
- 没有下一页时让 `when` 返回 false，当前列表 Request 正常结束。
