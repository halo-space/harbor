# Harbor Issues

这份清单记录当前 Harbor 在架构、功能边界、数据一致性、安全性和测试覆盖方面需要逐项确认或修复的问题。

处理规则：

- `P1`：会造成数据错误、任务丢失、重复执行或安全风险，优先讨论和修复。
- `P2`：不会立即破坏主流程，但会影响长期运行、扩展性或运维能力。
- `P3`：命名、使用说明和可维护性。
- 每项问题在边界确认后再修改实现。
- 设计文档不作为本清单的替代品；本文件只记录待处理问题和验证要求。

## P1

### 1. Request 重试重复累计统计

状态：已确认，已实现

修复前表现：

- 每次 Request 执行都会创建新的统计增量，并增加节点 `total`。
- Request 失败后进入队列重试，下一次领取会再次增加 `total`。
- Memory、MySQL、Redis 曾经会在每次结算时合并当前 Payload 的统计。

相关代码：

- `src/engine/request/task.rs`
- `src/scheduler/memory.rs`
- `src/scheduler/memory/settle.rs`
- `contrib/src/scheduler/mysql/settle.rs`
- `contrib/src/scheduler/redis/scripts/failure.lua`

历史问题：

如果统计语义是“逻辑 Request 数量”，同一个 Request 多次失败会被重复计入 `total`、`download` 等字段，最终统计会大于真实 URL 数量。

已确定边界：

- Counter 按逻辑 Request 统计，不按执行尝试统计。
- 同一个 Request 的重试不重复增加 `total`。
- `total` 表示逻辑 Request 进入节点一次，只累计一次。
- `done`、`filter`、`dedup`、`validate` 和 `download` 只在该逻辑 Request 最终结算时累计。
- 一条逻辑 Request 的最终结果只进入 `done / filter / dedup / validate / download` 其中一个字段。
- Request 最终成功时累计 `done`；Request 最终失败时累计对应的最终失败原因。
- `items` 复用同一个 `Counter`；`download` 只表示 Request 下载最终失败，不表示附件下载失败。
- Item 提交失败不新增 `store` 字段，继续通过 `error_item` 和日志表达。
- 重试中的中间失败不写入 `trace_stats`，只保留在当前执行过程和日志中。
- Memory、Redis、MySQL 必须使用相同的统计语义。

当前复查：

- 当前实现只在 Request 最终成功或最终失败时合并统计增量。
- 重试中的中间失败不会写入最终统计。
- 相关实现和回归测试已覆盖，保留本项用于记录统计合同。

修复方向：

把执行尝试期间的临时统计与最终结算统计分开。Scheduler 只合并逻辑 Request 的最终统计增量，并使用 Request 的最终结算身份保证重复提交幂等。

验证：

- 一个 Request 失败两次后成功，节点 `total` 只能统计一次。
- 一个 Request 达到最大重试次数后失败，节点统计仍与逻辑 Request 数量一致。
- Memory、Redis、MySQL 的结果一致。

### 2. Load 消费配置后初始化失败会丢失任务

状态：已确认，已实现

当前实现：

- `Load` 只有 `load()`，没有确认、释放或重新入队操作。
- Redis Load 使用 `LPOP` 取出任务配置。
- 取出后如果 DSL 校验、初始 Request 生成或 `scheduler.init` 失败，Runtime 只记录日志。

相关代码：

- `src/load.rs`
- `contrib/src/load/redis.rs`
- `src/engine/runtime.rs`

问题：

配置从队列消费后，如果初始化失败，原消息不会自动恢复。当前项目明确保持“Worker 领取配置后即从配置队列移除”的边界，不新增配置 Ack、租约或处理中队列。

已确定边界：

- 配置入队前完成 `Message.validate()`。
- Worker 消费配置后执行 `init_task`。
- Scheduler 临时不可用时，Worker 本地最多重试 5 次，使用递增退避。
- DSL、配置、初始 Request 生成等非临时错误不重试，直接记录终态错误。
- 重试耗尽后记录 `task_id / trace_id / error`，不自动重新入队，由人工处理。

残余架构风险（按约定保留）：

- 当前语义是配置队列的 at-most-once 消费：`load()` 返回后消息即视为已移除。
- Redis 使用 `LPOP`；消息反序列化失败、运行时校验失败或初始化最终失败时，原消息不会恢复。
- 如果外部没有保留任务配置的持久化事实源，Worker 崩溃或初始化失败可能造成配置任务永久丢失。
- 这不是当前实现遗漏，而是“消费即移除”边界带来的可靠性取舍，当前版本按约定接受。

已处理方式：

保留 Load 的消费即移除语义，只在 Worker 的任务初始化阶段增加有限的 Scheduler 临时错误重试。

验证：

- Scheduler 临时失败时按 5 次退避重试。
- 配置错误不会重试。
- 初始化成功只执行一轮。
- 多 Worker 同时消费时不会重复初始化同一配置。

### 3. 默认 Worker 无法领取 Browser Request

状态：已确认，已实现

当前实现：

- `Memory::new()` 默认只声明 HTTP 能力。
- 只在 Scheduler 上声明可领取的抓取模式，使用者确保 Downloader 支持所选模式。

相关代码：

- `src/scheduler/memory.rs`
- `worker/src/builder.rs`

问题：

DSL 生成 Browser Request 后，默认 Memory Scheduler 不会领取，Request 会留在队列中等待。

修复方向：

默认 Worker 使用只领取 HTTP 的 Memory；同时抓取两种模式时，使用
`Memory::new().with_modes([Mode::Http, Mode::Browser])?` 并通过 `.with_scheduler(...)` 注入。

验证：

- HTTP Worker 不领取 Browser Request。
- Browser Worker 可以领取 Browser Request。
- 替换 Scheduler 后，只按新 Scheduler 声明的模式领取。

### 4. Request 状态编码与数字状态约定不一致

状态：已确认，已实现

当前实现：

- Rust 内部继续使用 `State` 枚举，Wire 和 Snapshot 使用数字序列化。
- MySQL 的 Request 和 completion 状态使用 `TINYINT UNSIGNED`。
- Redis Hash 中使用数字字符串保存状态，Lua 状态判断与 Wire 数字一致。

相关代码：

- `src/net/request/contract.rs`
- `contrib/src/scheduler/mysql/settle.rs`
- `contrib/src/scheduler/redis`

问题：

之前约定过状态使用数字表示，旧字符串语义会让不同后端和传输结构不一致。

已确定边界：

- Request 状态固定为 `0=pending, 1=processing, 2=done, 3=failed`。
- Worker、Task、Event 等其他对象后续分别定义自己的状态合同，不复用 Request 状态。
- Core、Snapshot、Redis、MySQL 使用同一组 Request 数值状态。

修复方向：

已同步修改 Core、Redis、MySQL、Snapshot 和测试，不保留旧字符串兼容解析。

验证：

- 所有 Scheduler 的状态读写一致。
- 旧状态不会被静默解析成错误状态。
- 状态转换和存储测试覆盖 pending、processing、done、failed 全路径。

### 5. 租约自动回收规则需要统一

状态：已确认，已实现

当前实现：

- lease_time 只用于当前租约的所有权校验和 Worker 续租。
- Memory、MySQL、Redis 的领取流程都不会因为 lease_time 到期自动回收 Request。
- MySQL、Redis 提供显式 `recover_worker(worker_id)`，只处理已经标记为 offline 的 Worker 持有的 Request。

相关代码：

- `src/scheduler/memory/claim.rs`
- `src/scheduler/memory.rs`
- `contrib/src/scheduler/mysql/request.rs`
- `contrib/src/scheduler/redis/scripts/claim.lua`

边界：

- lease_time 不作为自动回收触发条件。
- 只有外部健康检查先把 Worker 标记为 offline，之后才能调用 `recover_worker(worker_id)`。
- 回收条件是 `state = processing` 且 `leased_by = worker_id`，不检查 lease_time。
- 回收会清空 `leased_by`、重置 `lease_time` 并重新入队；下一次 claim 递增 version。
- 无论是否完成 ack，离线 Worker 回收都不消耗 Request 的 requeue_count；回收后统一重置为 0，
  因为这是执行环境故障，不是 Request 业务重试。已 ack 的 Request 排除原 Worker，
  未 ack 的不新增失败记录。MySQL 和 PostgreSQL 在原 namespace 内回收，依据
  `completions.state = 3` 还原 `Request.failed_workers`，不单独维护排除表。
- 旧 Worker 的 Ack 仍须通过 `leased_by + version` 校验，回收后的旧 Ack 必须失败。
- Worker offline 状态检测与 Request 回收是两个独立动作。
- Memory 是进程内存储，不维护可供外部恢复的 Worker 状态；进程退出后由进程状态丢失语义处理，不提供租约超时回收。

验证：

- 长任务在 lease 到期但 Worker 仍在线时不会被重复领取。
- Worker 离线后的 Request 能按约定被其他 Worker 接管。
- 旧 Worker 的 Ack 按 `leased_by + version` 正确失败。

### 6. 附件下载缺少目标地址安全策略

状态：已确认，已实现

当前实现：

- Local Attachment Downloader 只允许 `http` / `https`，并拒绝带凭据的附件 URL。
- 默认拒绝 `localhost`、回环、私有、链路本地、未指定、组播和保留地址。
- 域名会先解析并检查全部结果地址，解析失败或没有地址时拒绝下载。
- 关闭 `reqwest` 自动重定向，由下载逻辑逐跳处理并校验目标；重定向最多 10 跳。
- 超时、大小限制和重试仍沿用附件统一配置。

相关代码：

- `src/item/attachment.rs`

问题：

附件地址来自页面或 Item 字段时，恶意页面可能诱导 Worker 请求内部服务，形成 SSRF。

验证：

- localhost、私有 IP、非 HTTP(S) 地址被拒绝。
- 重定向到不允许的域名或内网地址在下一跳请求前被拒绝。
- 超时、大小限制和重试仍保持有效。

残余安全风险（已确认，按约定保留）：

- 域名安全检查与实际 HTTP 连接之间存在两次 DNS 解析的时间窗口。
- DNS rebinding 或解析结果变化时，检查通过的域名可能在实际连接时指向内网地址。
- 当前策略用于降低普通 SSRF 风险，不作为严格的网络隔离边界；严格网络隔离由部署环境的出站策略负责。

## P2

### 7. Memory Scheduler 缺少历史数据清理

状态：已确认，已实现

当前实现：

Memory 提供显式 `Memory::cleanup(before)`，清理超过截止时间的终态历史。
清理不会触碰排队中或 processing 中的 Request。

相关代码：

- `src/scheduler/memory/state.rs`
- `src/scheduler/memory.rs`

清理规则：

- 只清理已经完成或最终失败、且所有完成记录都早于 `before` 的 Request。
- 同步删除这些 Request 的 `completed`、`request_hashes` 和残留确认记录。
- 只有没有活动 Request 的 Trace 才会清理 `trace_snapshots`、`trace_stats` 和内部活动时间。
- `done / failed` 累计计数不回退。
- 清理是 Memory 后端的显式能力，不加入 `Scheduler` 公共 trait，也不自动启动 Cron。

### 8. 动态 Load 配置缺少完整的消费前校验

状态：已修复。第 26 项已将相同校验接入普通 Worker 动态入口。

当前实现：

- `Load.load()` 返回配置后，立即执行运行前校验。
- 校验通过后才进入 `Scheduler::init`。
- 动态 Rules 配置会检查 AI Provider、Item Function 和 Item Schema。
- `Load` 已确定的消费即移除边界保持不变。

相关代码：

- `src/engine/rules.rs`
- `src/engine/runtime.rs`

错误规则：

- 配置、DSL、AI、函数或 Schema 错误不重试，记录 task_id、trace_id 和错误。
- Scheduler 临时错误继续复用当前 Message，按初始化退避策略重试。
- 不修改 `Load` 或 `Scheduler` 公共接口，也不增加确认、死信或回队列机制。

### 9. `download` Middleware 与 AttachmentDownloader 的边界容易误解

状态：已确认，已实现

当前实现：

- `download` 作为 `before_item` 的内置 Middleware 名称注册。
- Registry 对 `download` 做特殊分支处理。
- 真正的下载实现通过独立 `AttachmentDownloader` 注入。

相关代码：

- `src/middleware/registry.rs`
- `src/item/attachment.rs`

边界：

- `download` Middleware 负责决定当前 Item 是否执行附件下载流程。
- `AttachmentDownloader` 负责具体的附件下载实现。
- `with_middleware("download", ...)` 只控制下载流程，不替换下载器。
- 用户需要替换下载实现时，使用 `with_attachment_downloader(...)`。

实现结果：

- `before_item.download` 默认挂载且只有一个实例，不接受 `key`；可用 `skip: true` 跳过附件下载并保留 Item。
- 自定义 `AttachmentDownloader` 通过 `with_attachment_downloader(...)` 注入。
- `rules_node_can_skip_item_download_middleware` 已覆盖跳过下载路径。

### 10. Cron 当前只有表达式解析能力

状态：已确认，已实现

职责边界：

- 支持五位 crontab 表达式。
- 支持 IANA 时区。
- 判断当前时间是否到期。
- 计算下一次执行时间。
- 支持一次性任务、周期性任务和工作日限制等表达式能力。
- Cron 不创建 Request，不解析 DSL，不调用 Worker，不管理 Scheduler，也不保存 Item。
- 任务配置读取、到期后的消息写入 Load 队列和失败恢复属于外部 Cron / 调度应用层。
- Worker 从 Load 队列读取任务配置后，再根据 DSL 初始化 Trace 并生成 Request。

相关代码：

- `contrib/src/cron.rs`

实现结论：

`halo_harbor_contrib::cron` 只提供表达式解析、到期判断和 `next_time` 计算，不提供完整 Cron 控制面。

实现结果：

- `Crontab` 支持五位表达式和 IANA 时区。
- `next_at` 和 `next_time` 已覆盖下一次执行时间计算。
- `halo_harbor_contrib::cron` 不创建 Request、不调用 Worker、不管理 Scheduler。
- Cron 相关单元测试 3/3 通过。

### 11. 删除旧控制面设计后的文档残留检查

状态：已处理（仅本地忽略的设计文档）

问题：

已经删除的旧控制面设计不属于当前 Harbor 架构。文档如果继续保留旧名称，会把已经删除的调度
模式重新带回实现和使用说明。

当前复查结果：

- 核心源码、README、架构文档和 `.gitignore` 下的 `docs/chapters`、`docs/master`、
  `docs/TODO.md` 已完成清理；这些设计文档按约定不提交 Git。
- 后续新增文档不得重新引入这些旧概念。

验证：

- 旧控制面关键词扫描无结果。

### 12. Release 重试需要幂等

状态：已确认，已实现

复查结果：

Worker 在未开始执行前释放 Request 时，数据库后端会先写回队列，再清理 processing 状态。
如果事务已经提交但响应丢失，Worker 重试 release 时，Request 已经是 pending，当前实现会把这次
重试报告为状态错误。但 Engine 已将 `StateMismatch`、`RequestNotFound` 等所有权丢失错误归类为
可安全结束的释放结果，因此数据实际已经回到队列时，不会再把当前 Request 判为执行失败。

相关代码：

- `src/engine/request/task.rs:132-140`
- `contrib/src/scheduler/postgres/settle.rs:51-78`
- `contrib/src/scheduler/mysql/settle.rs:51-78`
- Redis release 脚本

已确定边界：

- `Scheduler::release` 只接受当前有效的 `processing + leased_by + version`，不把所有 `pending`
  Request 都视为重复成功。
- Engine 的释放重试遇到 `StateMismatch / RequestNotFound` 等 ownership-loss 错误时，按“可能已经
  提交成功”收敛，不把当前 Request 再判为执行失败。
- 旧版本、其他 Worker 或非法状态仍然返回所有权或状态错误；Ack 继续校验 `leased_by + version`。
- Memory、Redis、MySQL、PostgreSQL 保持这一公共边界，不新增数据库字段。

实现与验证：

- `src/engine/request/task.rs` 已覆盖“首次提交后响应丢失、重试返回 `StateMismatch`”场景。
- `release_retry_converges_after_commit_response_loss` 回归测试已通过。

### 13. YAML 解析依赖存在维护风险

状态：已处理

问题：

Harbor 自己的 YAML 入口已切换到 `serde-saphyr 3.0.0-rc.1`。它直接提供 Serde 反序列化，
要求 Rust 1.89+，不由 Harbor 自己维护解析器分叉。

`halo-validator 0.3.1` 已移除 `serde_yaml_ng` 传递依赖，当前依赖树中不再包含
`unsafe-libyaml`。

依赖路径：

- `Cargo.toml` 的 `serde-saphyr` 配置
- `halo-validator 0.3.1` 不再引入 `serde_yaml_ng` 或 `unsafe-libyaml`

边界：

- Harbor 不再直接依赖 `serde_yaml_ng`，也不在内部维护 YAML 解析器分叉。
- 解析能力由外部 `serde-saphyr` 与 `halo-validator` 提供，Harbor 只使用公开 API。

验证：

- `cargo check --workspace` 通过。
- 配置和登录 YAML 测试通过。
- `cargo tree -i unsafe-libyaml --workspace` 确认该依赖不存在。

### 14. 外部真实环境验收未纳入默认自动化

状态：已处理，按约定保留

问题：

EastMoney、X、真实 HTTP、Browser/ChromeDriver 和真实数据库测试目前都需要显式环境，默认测试不会
访问网络、浏览器或外部服务。因此默认 CI 通过并不等于这些真实链路已经持续验收。

现状：

- 默认 `cargo test --workspace --all-targets` 保持确定性并已通过。
- 真实网络和浏览器测试使用 `#[ignore]` 或独立环境开关。
- PostgreSQL、MySQL、Redis 测试需要对应服务。

处理方向：

- 保留默认测试的离线确定性。
- 已增加 `scripts/acceptance.sh`，提供 `network / browser / x-account / all` 四种入口；
  缺少依赖时明确跳过并给出原因。
- 不增加默认 CI 的外部服务依赖，也不新增手动 CI Workflow。
- 真实验收由具备对应服务和凭据的环境直接执行脚本完成。

最近验收：

- 真实 EastMoney 列表、详情和 JSON 解析测试通过。
- 真实 HTTP POST 测试通过。
- 使用本机 ChromeDriver 158 的 EastMoney Browser 完整 Graph 测试通过。
- X 公开主页 Browser 测试重跑通过；首次运行受公开页面加载时序影响失败，未形成稳定代码失败。
- 使用同一份 EastMoney Rules 配置和 Redis Scheduler，强制终止 Worker 01 后保留未结算 Request；外部健康检查
  标记其 offline，显式 `recover_worker` 回收 1 条 Request，Worker 02 接管后 ready/processing 均归零。
- 重启接管场景产生 420 条成功 Request completion，已完成 Request 没有重复执行。
- 使用 `requeue_limit: 1` 验证失败重试：Worker 01 失败后 Request 以 `requeue_count=1` 重新入队，Worker 02
  再次领取；第二次失败后进入 `state=3`，`download` 失败统计为 1，未记为成功。
- 旧的重启验收中，8 个 Trace 的 64 条 Request 均成功结算，但 48 条详情中有 30 条计入 `filter`，
  Redis Store 只收到 18 条 Item。历史数据未保留每次响应的 HTTP 状态，无法还原全部过滤原因。
- HTTP 状态校验移至 `after_download.validate` 后，使用原东财 DSL、Redis Scheduler 和 Worker
  在独立 Redis 重新跑 8 个 Trace。16 次列表、48 次详情共 64 条 Request，55 条首次返回 200，
  9 条详情首次返回 514、重试一次后返回 200，共 73 次 HTTP 请求。所有 `requeue_count` 为 0。
  每个 Trace 均写入 6 条 Item，共 48 条。按 Request ID 对照列表和详情 HTML，基金代码、全称、
  类型、管理人、经理均匹配，无漏项或重复写入。

## 已确认保留的边界

### 15. RedisBloom 去重接受概率性误判

状态：边界已确认，按约定保留

优先级：P2

问题：

- RedisBloom 对 Request 使用 `BF.EXISTS` 查询，入队成功后用 `BF.INSERT` 写入；
  Item 仍使用 `BF.INSERT` 查询并写入。见第 39 项。
- Bloom Filter 允许 false positive，未产生过的 Request 或 Item 可能被判断为已存在。
- 这会直接跳过有效数据，属于“减少重复”和“保证不漏数据”之间的架构取舍。
- 当前版本接受这种概率性误判，不把它作为实现缺陷处理。

相关代码：

- `contrib/src/middleware/dedup.rs`

已确定边界：

- Redis 去重允许概率性丢弃，语义是尽量减少重复，不保证绝对不漏数据。
- `error_rate` 是业务可接受的误差参数。
- Redis 去重继续依赖 RedisBloom/Redis Stack，不改为精确 Redis Set。

### 16. JSONL Store 不是幂等写入

状态：已确认，按约定保留

优先级：P2

问题：

- JSONL 使用追加写入，不根据 Item ID 做幂等判断。
- 写入已经落盘但响应返回失败时，Engine 会重试同一个 Payload，可能产生重复行。
- 现有测试已经固定了“允许重复提交”的行为。
- 这是 JSONL 的 at-least-once 存储契约，不视为实现缺陷。

相关代码：

- `src/item/store.rs`
- `src/item/jsonl/output.rs`
- `src/item/jsonl/tests.rs`

已确定边界：

- 默认 JSONL 只保证 at-least-once，不保证 exactly-once。
- Harbor 不为 JSONL 增加幂等索引、旁路状态表或业务去重逻辑。
- 需要幂等写入时，由用户注入自定义 `Store`，自行使用唯一约束、upsert 或其他策略实现。
- Item ID 不自动升级为 JSONL 的业务去重键。

### 17. 登录 URL 匹配规则需要统一

状态：已实现

优先级：P2

问题：

- Browser 登录状态检查和登录动作等待都需要使用同一个 URL matcher。
- 现有字符串前缀匹配可能把 `https://example.com.evil.com` 当成
  `https://example.com`，路径前缀也可能产生非预期匹配。

相关代码：

- `src/downloader/browser.rs`
- `src/harbor/login.rs`

已确定边界：

- `check.url` 和 `wait.url` 必须是完整 HTTP(S) URL。
- 比较 scheme、host、port 和 path，不能使用字符串前缀匹配。
- 忽略 query 和 fragment，允许登录回调参数变化。
- 不同 host、scheme、port 或 path 都视为不匹配。
- 路径变化较大时使用 selector 或 cookie 检查，不使用模糊 URL。

### 18. Request timeout 默认值与零值语义

状态：已实现

优先级：P2

问题：

- Request 的 `timeout` 单位统一为毫秒。
- 未配置 `timeout` 时，框架默认使用 `600000` 毫秒（600 秒）。
- 显式配置 `timeout: 0` 表示等待 0 秒，Request 立即超时。
- 正数按毫秒执行；HTTP 和 Browser 使用相同的默认值与零值语义。
- 重试时，每次尝试重新使用完整的 Request timeout；`retry.backoff` 不计入当前尝试的 timeout。

相关代码：

- `src/net/request/config.rs`
- `src/net/request/snapshot.rs`
- `src/downloader/http.rs`
- `src/downloader/browser.rs`


### 19. Request URL 禁止携带凭据

状态：已实现

优先级：P2

问题：

- 目标 Request URL 不允许携带 username/password。
- URL 只保存 scheme、host、port、path 和 query。
- URL credentials 可能进入 Snapshot、数据库、本地文件或错误上下文，必须在入口拒绝。

相关入口：

- `src/net/request/contract.rs`
- `src/net/request/snapshot.rs`

已确定边界：

- `Request::new`、DSL 生成 Request、Response 继续生成的 Request 和 Snapshot 恢复都必须拒绝 URL credentials。
- 账号、密码、Token、Cookie 使用 `vals`、headers、cookies 或 `spider.login` 的 `$vals.xxx` 引用。
- 代理 URL 的认证信息属于代理配置，不与目标 Request URL 混用。

### 20. Redis Load 使用轮询而不是阻塞消费

状态：已确认，按约定保留

优先级：P2

问题：

- Redis Load 使用 `LPOP`，没有数据时每 500ms 轮询一次。
- Worker 数量增加后，会产生持续的空轮询 Redis 请求。
- 当前实现没有 Ack/Requeue，因此改成阻塞读取时仍需保持既定的消费即移除语义。
- 当前保留非阻塞轮询，不引入独立阻塞连接。

相关代码：

- `contrib/src/load/redis.rs`

已确定边界：

- 继续使用 `LPOP + 500ms` 轮询。
- Redis 断开时立即返回错误，由现有 `ConnectionManager` 和 Runtime 重试路径处理。
- 不增加独立阻塞连接、阻塞读取、Ack、Requeue 或 Consumer Name。
- 这是当前版本接受的性能取舍，不作为功能缺陷处理。

### 21. Browser 自定义 Header 能力是受限的

状态：边界已确认，按约定保留

优先级：P2

问题：

- Browser Downloader 只允许少量浏览器导航相关 Header。
- `Authorization`、`X-Token` 等自定义 Header 会被拒绝。
- 这是为了避免 Header 通过页面子资源、跨域重定向或复用 Session 泄露。
- 这符合“Browser 只负责页面导航、不负责通用 API”的边界。

相关代码：

- `src/downloader/browser.rs`

已确定边界：

- 保持 GET 页面导航的 Header 限制。
- Browser 不支持使用 Authorization、X-Token 等敏感 Header 调用 API。
- 认证使用 Cookie、`spider.login`、Request `vals` 和登录后的 Session Cookie。
- 后续如需支持敏感 Header，必须设计按 Request 隔离的 CDP 请求拦截，不在第一版扩展。

### 22. 自定义附件下载器失败后的 Item 状态

状态：已确认，已实现

优先级：P2

问题：

- 自定义下载器曾能在成功确认前修改 Item，导致重试使用部分修改后的媒体信息。

相关代码：

- `src/middleware/registry.rs`
- `src/item/attachment.rs`
- `src/item/contract.rs`

已确定边界：

- `AttachmentDownloader` 只读 Item，返回选中媒体字段的 `item::Values`。
- 下载成功且整批校验通过后，框架才一次性写入 Item。
- 框架不增加 Item 快照、回滚或新的 Item 类型。
- 内置和自定义下载器都遵守同一条失败状态约束。

实现结果：

- 内置 `Local` 和自定义下载器均由框架校验、合并下载结果，详见第 68 项。

验收要求：

- 失败后的下一次重试仍使用原始 Item。
- 自定义下载器成功后，修改后的媒体信息可以继续进入 Item Store。

### 23. 附件下载最终失败的统计口径

状态：已确认，已实现

优先级：P2

问题：

- 附件下载重试耗尽后记录错误日志，并继续提交 Item。
- Item 仍会进入 Store，并累计 `items.done`。
- 附件下载失败不增加 `items.download`。
- `items.download` 只表示 Request 下载最终失败。

相关代码：

- `src/middleware/registry.rs`
- `src/engine/event/item.rs`
- `src/stats/counter.rs`

已确定边界：

- 附件下载失败仍算 Item 成功，并保留原始媒体信息。
- 附件下载失败不阻止 Store 提交。
- 附件下载失败只通过错误日志表达，不写入 `items.download`。

实现结果：

- 当前 `before_item` 附件下载耗尽重试后保留 Item，并继续进入 Store。
- 当前附件失败路径不会调用 Request 的 `download` 统计，也不会改变 Request 状态。
- `exhausted_attachment_download_retries_keep_request_successful` 已覆盖附件失败不影响 Request 成功。

### 24. Request 级 topic 是否可以覆盖代码模式 topic

状态：已确认，已实现

优先级：P2

问题：

- 当前代码模式通过 `Engine::with_topic(...)` 设置默认 topic。
- `Tx::request()` 会把 Trace 中的 vals 补充到 Request；如果 Request 已经存在同名 `topic`，会保留 Request 原值。
- 因此代码模式可以通过单条 Request 的 `vals.topic` 覆盖 `with_topic(...)` 的值。
- DSL 模式已禁止在 start 和 edge Request 的 vals 中直接定义 `topic`。

相关代码：

- `src/harbor/tx.rs`
- `src/engine/builder.rs`
- `src/config/validate/harbor.rs`
- `src/config/validate/graph.rs`

已确定边界：

- `topic` 是 Spider 级存储路由配置，不允许 Request 级覆盖。
- DSL 的 `spider.topic` 优先于代码模式的 `Engine::with_topic(...)`。
- 没有 DSL topic 时使用 `Engine::with_topic(...)`；两者都没有时使用 Spider `name()`。
- DSL 和代码模式都禁止通过普通 Request `vals.topic` 改写最终 topic。
- 如果未来需要动态 topic，另设计明确 API，不复用普通 `vals`。

验证：

- DSL topic 覆盖代码模式 fallback topic。
- 代码模式 Request 不能通过 `vals.topic` 覆盖 `with_topic(...)`。
- 没有显式 topic 时回退到 Spider `name()`。

实现结果：

- `Tx::request()` 现在强制使用 Trace 中的 Spider 级 topic。
- 已增加 Request 级 `vals.topic` 不能覆盖 Trace topic 的回归测试。

### 25. Redis claim 后损坏 Request 的处理

状态：已确认，已实现

优先级：P2

问题：

- 无效 Request 不得进入 Redis 队列；配置、DSL、Node、URL、Snapshot 结构等可验证问题必须在入队前拒绝。
- 批量入队时，只要有一条 Request 无法生成合法存储记录，整批不写入，避免部分入队。
- Redis claim 后如果仍发现记录无法反序列化，或缺少 `segment` / `version`，说明 Redis 存储数据已损坏。
- 正常业务失败，例如 HTTP 404、解析失败和附件下载失败，不属于入队错误，按执行阶段处理。

相关代码：

- `contrib/src/scheduler/redis/request.rs`

已确定边界：

- 入队前拒绝所有可验证的无效 Request。
- claim 阶段发现的存储结构异常不进入业务重试，不新增死信或隔离状态。
- 正常 Request 继续执行；损坏记录记录完整错误日志，由人工清理。

实现结果：

- Redis 入队会先完成整批 Request 的校验、Snapshot 转换和序列化，再执行 Redis 写入脚本。
- 任一 Request 无法生成合法存储记录时，整批在写入前失败，不会部分入队。
- claim 阶段发现无法识别身份的损坏记录时，不进入业务重试，不新增死信或隔离状态，保留错误日志供人工清理。

## 代码复查

编号沿用本文件。已确认的处理不改变配置消费、Request 调度和 Item 存储的职责。

本轮 19 项已全部处理。第 39 项修复后工作区测试通过，6 项按测试配置忽略；
第 28 项修复后重新联调通过 Redis 66 项、MySQL 26 项、PostgreSQL 4 项。另启用 Chrome 158 验证
9 项 Browser 用例，包括多跳导航、iframe、同名 Cookie 覆盖后恢复及会话超时重建。

### P1

- [x] 26. 配置入队与初始化：Memory、Redis 的 `Message::validate` 都必须拒绝没有 DSL
  的配置消息。两个 Engine 构建入口复用 AI、Item 函数、Schema 和 topic 校验。无效配置
  不进 Scheduler，合法配置仍可继续处理。关联 2、8、24；不限制代码模式的 Trace。
- [x] 27. 停机：停止 Load 和领取 Request；让已返回的配置完成初始化后关闭资源。
  验证空队列、中途停机、退避中停机和加载任务异常，不新增 Ack 或回队列。
- [x] 28. 同 ID 重启必须先回收旧 Worker 持有的全部 processing 请求。关联 5。
  Redis、MySQL、PostgreSQL 均已验证：旧 Worker 已离线或心跳过期但仍持有请求时，
  拒绝新进程注册，不按下载模式缩小检查范围。心跳过期不触发回收；确认离线后，
  由其他调度器显式执行 recover_worker，回收完成即可用相同 ID 注册。
  保留在线进程的幂等注册；领取时核对注册凭据，旧进程不能借新进程的身份继续领取。
- [x] 29. Browser 导航：只用主文档的状态和响应头，记录完整重定向链，逐跳检查
  allowed_domains；显式 Cookie 不能导致两次访问。用真实 Chrome 验证。
- [x] 30. Browser DOM：渲染后的 UTF-8 字符串不能按原网页的 GBK 等编码再次解码。
  同时保留 HTTP 原始字节的编码识别。
- [x] 31. Browser Session：创建会话和等待串行锁也要计入超时；旧会话失败不能
  移除同 ID 新会话。覆盖同会话并发与失败重建。

### P2

- [x] 32. Redis Item 去重的 ttl=0 与 Request、Memory 不一致。禁用时应直接放行，
  不访问 Redis；有限的正 TTL 仍按 RedisBloom 的现有约束拒绝。
- [x] 33. 下载、解析错误回调失败掩盖原始错误，下载统计漏记。按 Item 的方式记录
  回调错误，保留原错误，最终失败只计一次。
- [x] 34. Request 接受 Item、Spider 专属 hook。配置和代码入队校验应一致。
- [x] 35. 代码节点名 items 与 Item 统计冲突。与 DSL 共享保留名约束。
- [x] 36. Load 初始化失败日志固定写 5 次。区分一次配置失败和多次临时错误。
- [x] 37. 自定义 Load 的 None 语义不清。明确空队列等待、数据源结束和临时错误。
- [x] 38. Redis 回收全量读取 processing 并串行读取所有快照。先按 Worker 筛选、
  使用 ZSCAN 和最多 128 条的归属查询，回收前复核归属，沿用现有索引。
- [x] 39. Request 入队前只查询已有指纹，同批去重只保留通过全部中间件的请求。
  `Scheduler::push` 成功才写入 Memory 或 RedisBloom。入队失败、请求被跳过时不写指纹。
  并发查询可能重复放行；写指纹失败只记录警告，不把已成功的入队改判失败，不删除 Bloom 位。
  Item 去重不变。已验证连续两次入队失败后相同 URL 仍可入队，成功后跨 Worker 去重生效。
  覆盖同批重复、后续中间件跳过、指纹写入失败和 Redis 键类型错误。

### P3

- [x] 40. 命名：IDLE_INTERVAL、TIMEOUT_MILLIS、MAX_BODY_BYTES、NAMESPACE；
  Scheduler 通过 `with_modes` 声明抓取模式，Redis Store 的 `with_namespace` 改为链式。
  同步示例和手册。
- [x] 41. 动态初始化重复组装，task_initializer 与 init_task 分工不清。合并公共路径；
  增加通过构建入口的测试，不仅测试内部函数。
- [x] 42. Browser 运行错误被标成 HTTP 配置错误。区分配置错误和驱动运行错误。
- [x] 43. Browser 文件混合会话管理、导航、登录、Cookie 和响应。随 29 至 31 按职责拆分。
- [x] 44. MySQL、PostgreSQL、Redis 共享 Worker 配置、模式及心跳校验。两套 SQL 共享注册标识生成，
  保留各自方言、事务和锁。涉及回收策略的变更等 28 确认。

## 使用者视角复查

本轮 10 项均已完成。

### P1

- [x] 45. 混合队列：默认 Rules Worker 领取 Code Trace 的 index 后没有解析就记为 done。
  已阻止静默成功，保留自定义 Spider 的 index。真实 Redis 混合队列复测：
  重新入队上限为 0 时，误领后在解析阶段失败，state=3、index.done=0。
  按解析能力分别配置 Load 队列和 Scheduler namespace。MySQL、PostgreSQL 只在 requests、
  queues 上区分 namespace，Worker、Trace、Request ID 仍全库唯一。失败排除直接查 completions，
  已验证跨队列领取、结算、重试、离线回收以及旧库迁移。
- [x] 46. Item 去重：同一 code 的空标题先被拒，修正后仍被过滤。复用 39 的批内去重，
  校验跳过、Store 失败不占指纹，成功提交后再记录；Memory 与 RedisBloom 一致。
- [x] 47. Worker 上限：同 ID 从 2 改成 5 重启，首次心跳前后 Redis 是 5→2，
  MySQL 和 PostgreSQL 是 2→5。首次注册取配置，已有记录优先，注册与心跳的生效值应相同。
  修复后实测 Redis Stack 7.4、MySQL 9.7.1 和 PostgreSQL 17 均为 2→2。

### P2

- [x] 48. Rules 的 item.each 在列表末页仅有一条匹配时要求数组。空结果跳过，单条一次，
  多条逐条处理，不改变普通字段的类型，不要求 default: []。
- [x] 49. Worker 示例与能力：默认只注册 item，示例的 fn: save 需要自定义 Spider。
  Worker 已支持 with_ai。用 submit 向 Redis 提交两次，常驻 Worker 实际抓到两条
  Example Domain 并写入 JSONL；未注册的 save 在校验日志中带 task_id、trace_id 和 phase。
- [x] 50. 静态规则与动态配置不能互相覆盖。混用时不消费队列，具体入口约束见第 104 项。
- [x] 51. 混合 Downloader 只能接收内存 Cookie Store 的 Browser。验证注入 Redis Cookie Store
  后仍可按模式分发 HTTP 和 Browser，不改变 Download 接口。

### P3

- [x] 52. Request 链式配置统一为 `with_*`，补充 `with_timeout(ms)`，过程宏支持
  `with_node(Self::detail)`。中间件 `with_retry` 只控制阶段重试；`with_requeue_limit`
  控制失败后重新入队的上限。DSL 只配置 `requeue_limit`，实际次数由调度器维护。
  Request、Snapshot、Memory、Redis、MySQL、PostgreSQL 统一使用 `requeue_count` 和
  `requeue_limit`。修复 Redis 恢复失败少一次入队的问题，验证旧版快照在两种 SQL
  后端迁移后可正常领取。
- [x] 53. Rules 复用 Engine 的配置、执行器和运行时装配。Worker 继续通过同一个 Engine 注入能力。
- [x] 54. 使用手册：Redis Store 用 RPUSH，FIFO 消费应为 BLPOP；补充持久调度的任务来源、
  Worker 示例的运行依赖以及各自职责。

## 外部接入与数据一致性复查

### P1

- [x] 55. 同一任务、同一节点按 URL 分别对 Request 和 Item 去重，首次 Item 被误过滤。
  指纹纳入对象类型，保留同类跨 Trace 去重与成功后记录。Memory、RedisBloom 回归通过。
- [x] 56. Redis Scheduler 和 Store 共用命名空间，合法 topic `traces` 与调度哈希冲突。
  调度默认使用 `crawler`，结果默认使用 `output`，保留自定义 `<namespace>:<topic>`。
  同库实测 `crawler:traces` 为哈希，`output:traces` 为列表，读写互不影响。
- [x] 57. 补齐手册依赖 `serde_json`，Rules 的宏参数只放在 impl 上。
  CI 直接编译两份手册的 Worker 和中文手册的最小代码、Rules 示例。

### P2

- [x] 58. Rules 的 `each` 使用内置处理时按页提交，保留逐行校验、去重和自定义函数。
  真实 HTTP 验证 8 条结果只提交 1 次。回归覆盖失败后按原批次、原 ID 重试。
- [x] 59. 动态 URL 跳过 `null`、空字符串和纯空白；空数组或全空时正常结束该分支。
  保留原始下标对齐 `vals` 和 `idx`，长度不符或类型错误仍报错。已覆盖 JSON、CSS 和
  URL 拼接场景，验证第 3 条为空时第 4 条仍携带原值和 `idx=4`。
- [x] 60. 普通 Item 与 `each` 的显式 `vals` 只取指定来源。空字符串、零和空数组保留，
  `null` 或缺失时省略字段；仅未映射的字段按同名 `binds`、`fields` 顺序取值。
  覆盖快照往返、逐行必填校验和批量重试。节点去重键拼写错误在配置校验时报错，
  单行缺少已声明的键时不生成指纹，继续交给 Schema 校验。
- [x] 61. 仅代码模式创建 Trace 时使用 `with_attachment_config`。`with_rules` 和
  `with_load` 只读取 DSL 的 `spider.attachment`，混用在启动时、读取任务前报错。
  Rules 快照不接受顶层 `attachment`。两种模式都可用 `with_attachment_downloader`
  注册自定义下载器。已验证配置冲突、快照校验和代码模式自定义大小上限。

### P3

- [x] 62. `Request::new` 用绝对地址独立创建请求；`response.url_join` 只补全链接；
  `response.follow` 从当前响应派生请求，继承任务、Trace 和 `vals`。公开 API 测试已覆盖
  相对链接、最终页面地址和上下文继承。
- [x] 63. 保留 `with_*` 命名。Engine / Worker 的 `with_middleware(name, implementation)`
  提供实现，Request 的 `with_middleware(spec)` 挂载配置；附件下载器使用
  `with_attachment_downloader`。底层命名统一见第 72 项。

## 数据流与中间件复查

### P1

- [x] 64. 同一 `task_id + node` 内按对象类型、实例 `key`、有序字段路径和有序取值计算指纹。
  同一规则跨 Trace 去重，省略实例 `key` 时仍按字段路径区分。Redis 键结构不变。
  Memory 和 RedisBloom 已验证标题 A 不会拦截编号 A，批内、跨批次均能过滤同规则的重复值。
- [x] 65. 修复 `before_scheduler` 改写 `vals.topic` 导致 Redis 投错队列的问题。
  每个回调放行时检查路由，拒绝增删或覆盖，错误不输出实际值。已验证同值放行及普通业务字段可改。
- [x] 66. CSS 匹配多行时，缺失的普通文本属性或空文本用 `""` 保留行位置，不再把唯一
  有值的编号当作公共标量。全空时仍尝试后续提取规则并按默认值处理。
  已验证详情 Request 的 `vals`、公共标量和原始 `idx`，空 URL 只跳过对应行。
  多行请求改用边上的 `each`，按原始行判断 `when`，见第 143 项。

### P2

- [x] 67. Rust Item 构造失败时，用该行映射后的原始字段核对 `item.schema`。
  不合规的行只计入 `items.total` 和 `items.validate`，其他行继续提交。Schema 通过或
  所有 Item 校验实例均已跳过时，保留构造错误。正常行仍走原有中间件。
  Map 与强类型 Item 同批 7 行均为 2 条落库、1 条去重、4 条校验过滤；已覆盖 Store 重试、
  自定义逐行处理、整页无有效行和 Rust 模型不匹配。
- [x] 68. 下载器只读 Item，框架按媒体字段和数组位置合并结果。只有所有字段的数量、
  原始 `src` 和实际 `size` 校验通过才统一写回。已验证第二个附件超限时整批不生效；
  报错、超时、返回 5 字节但上限为 4 字节时，重试输入和最终 JSONL 均保留原媒体，
  Request 正常完成，`items.done` 为 1，`items.download` 为 0。
- [x] 69. URL 提取结果全为 null、空串或空白时继续尝试下一条规则。部分非空时按
  第 59 项保留原始行号。已验证 CSS 回退、JSON 默认值、非法类型和普通字段不受影响。
- [x] 70. `with_spider_middleware` 在启动时校验 hook，错误配置在领取配置前报错。
  已验证省略 hook、显式指定 `before_spider` / `after_spider` 和跳过的用法。
- [x] 71. `download` 先执行绑定的 `before_item` 回调，放行后按配置调用下载器。
  已验证 `Next::Skip` 过滤 Item、错误向上传递、`skip: true` 只跳过下载步骤。

### P3

- [x] 72. Registry、Engine、Rules 和 Worker 统一使用 `with_attachment_downloader`。
  下载器随 Registry 构建，移除额外的读写锁，内部调用与测试均使用同一个入口。

## 独立项目接入复查

### P2

- [x] 73. 自定义调度器遵守现有 `Scheduler + Init` 契约，由实现者负责转发。
  [中文手册](docs/usage.zh-CN.md#自定义-scheduler) 和 [英文手册](docs/usage.md#custom-scheduler)
  列出 12 个必选方法、4 个带默认行为的方法及完整示例。包装已有后端时要保留
  `lease` 等策略，不能遗漏转发而关闭续租。两个示例已纳入手册编译检查。
  已对比包装前后的初始化、租约、领取上限、离线回收、领取和归还、结算与错误传播，
  并实跑公开列表页抓取、JSONL 写入和 Ctrl-C 停机计数。

### P3

- [x] 74. `worker::Engine::run()` 先取出 Engine 和配置，再对 `runtime.start()`
  使用一次 `Box::pin`。调用方直接 `service.run().await?`，无需自行装箱。
  同一独立项目实测，默认 Worker 的 Future 从 28,648 降到 8,016 字节；
  Redis Load、Scheduler、自定义 Store 和附件下载器组合从 22,136 降到 2,912 字节。
  手册的 Redis 调度与默认 JSONL 组合为 9,040 字节。以上是本次构建的 Future
  大小，不是进程内存占用。已实测空闲等待、抓取、附件重试、写入和 Ctrl-C 停机。
  手册检查对 Worker 和自定义调度器示例启用 Clippy `large_futures` 检查。

### P1

- [x] 75. 1.0 前允许调整公共接口，版本按末位递增，不保留旧接口或兼容别名。
  同一份旧调用代码在已发布的核心包 0.4.0 上可编译，在当前源码上有 4 处预期错误。
  现行接口为 `Request::new`、`Response::url_join`、`Registry::with_attachment_downloader`
  和只读 Item、返回 `item::Values` 的 `AttachmentDownloader::download`。
  两份使用手册和 README 中的 Harbor 依赖均以 `=` 锁定：核心 0.4.1、contrib 0.7.1、
  Worker 0.5.1、宏 0.2.0。已核对 Cargo 解析结果，并用本地打包产物编译独立项目的
  代码模式、Rules、Worker 和自定义调度器示例。已有项目的宽松版本约束不会因此自动收紧。

## 发布包使用体验复查

复查版本：核心 0.4.1、contrib 0.7.1、Worker 0.5.1、宏 0.2.0。使用独立项目、GitHub 公开数据和隔离 Redis 验证。

### P1

- [x] 76. Rules 在 JSON 列表中逐行提取字段，缺失或 null 的位置用 `""` 占位，公共标量仍可广播。
  实测 [PR #3142](https://github.com/serde-rs/serde/pull/3142) 和 [Issue #3141](https://github.com/serde-rs/serde/issues/3141)：
  前者保留 `pull_request.url`，后者拿到 `""`。已覆盖稀疏链接、嵌套字段、过滤、切片与回退。
  列表到详情再写入 JSONL 的回归测试保留了全部三条基金记录，`002` 的 `title` 为 `""`，`003` 仍为 `"基金C"`。
- [x] 77. 列表展开按原始位置写入 `vals.idx`。空页不生成请求，单行仍为 1，跳过空链接不重排。
  JSON 列表经 `binds` 拼接仍保留单行；CSS 和正则动态链接可在请求模板中引用 `{idx}` 或 `{vals.idx}`。
  普通单地址不自动编号。已验证零行、单行、多行、链接回退和同页翻页；实测 GitHub `per_page=1`
  返回 [PR #3144](https://github.com/serde-rs/serde/pull/3144)，详情请求 `vals.idx=1`、`X-Row: 1:3144`。
- [x] 78. 解析阶段的 Rules `$vals`、`response.follow()` 和 `Tx` 统一使用 `Response.vals`。
  下一跳显式值优先，不补回被中间件删除的字段。领取身份、版本和路由保持不变，下载器及中间件不能改写 `topic`。
  已覆盖代码模式、Rules、解析重试和路由保护；实测 GitHub 列表的 `page` 从 1 改为 2，详情请求显式覆盖为 3，
  模板使用 3，已删除字段未恢复。

### P2

- [x] 79. HTTP 每次下载未指定 User-Agent 时生成 UA，同一重定向链复用，用户值优先。
  已验证跨源不转发自定义 UA，未配置和显式配置 UA 请求 GitHub PR #3142 均返回 200。
- [x] 80. HTTP 拒绝 `wait_selector` 和 `scroll`，Browser 只允许不带请求体的 GET。
  DSL 起始配置、后续节点、代码入队、快照恢复和内置下载器共用校验。合法 Browser 等待与滚动已通过回归。
- [x] 81. Memory 允许 `local` 再领。Redis、MySQL、PostgreSQL 排除该 Request 所有失败过的 Worker ID；
  即使只有 A 在线或 A 用同一 ID 重启，也不能重领。请求等待符合条件的 B，等待不消耗重新入队额度。
  已用 `requeue_limit=1` 在四个后端验证，B 领取时 `requeue_count=1`。阶段内重试仍由 `with_retry` 控制。
- [x] 82. 应用保留 `Memory`，通过 `.with_scheduler(scheduler.clone())` 与常驻 Worker 共享状态，
  自行定期调用 `cleanup(before)`。逐条检查包括首条在内的完成记录，只有所有版本均早于截止时间
  且不在排队或执行中的 Request 才清理。修复前保留两天仍误删刚完成的记录，修复后删除 0 条，
  重复结算成功，相同 ID 和快照不重复入队。独立项目连续抓取两轮 GitHub 数据，外部清理后仍能继续处理。
- [x] 83. `worker::Engine::with_attachment_config` 透传给核心，仅在新建 Code Trace 时生效。
  已验证自定义大小限制写入 Trace，和 `with_load` 两种组合顺序均在消费任务前报错。

### P3

- [x] 84. Worker 只保留 `worker::Engine::new(config)` 组装后调用 `.run().await` 的启动方式。
  应用按需注入 Load、Scheduler 或 Spider。空队列继续等待，通过 Ctrl-C 或 SIGTERM 正常停止。
- [x] 85. HTTP、Memory、Rules 和 JSONL 默认可用，`browser`、`ai` 按需编译，
  Worker 直接转发核心库的开关。contrib 的 `redis`、`mysql`、`postgres` 分别启用，
  Redis 浏览器 Cookie 存储需要 `redis` 和 `browser`。DSL 在校验时指出未启用的能力。
  `bash scripts/check-features.sh` 验证 9 组独立构建及依赖树。最小和全功能工作区回归、
  纯 HTTP POST、Chrome、Redis、MySQL、PostgreSQL 实测通过。

## 使用者接入与抓取结果复查

复查版本：halo-harbor 0.4.2、contrib 0.7.2、worker 0.5.2。

### P1

- [x] 86. 按 `$request.url` 计算去重指纹时，HTTP 忽略 fragment，Browser 保留 fragment。
  `normalize.enabled: false` 时两种模式均使用原始 URL，不修改 Request。已用东财排序地址验证
  Memory 去重，并通过 RedisBloom 联调；查询参数排序和过滤不影响 fragment。
- [x] 87. Worker 声明的抓取模式与实际实现不匹配时，不再把配置错误结算为 Request 失败。
  使用者负责让 `with_modes` 与 Downloader 一致。仅 `UnsupportedMode` 触发停读配置、停领请求；
  等已发出的领取结束后，通过 `release` 归还当前及未开始的请求，已执行中的请求正常收尾，Worker 返回错误。
  不消耗阶段重试或重新入队额度，不记抓取失败统计及失败 Worker；不自动切换模式，不涉及附件下载。
  已验证 Memory、Redis（含未启用 Browser）、MySQL、PostgreSQL、并发领取与修正配置后同 ID 重新领取。
- [x] 88. 生成请求地址的模板中，任一引用变量为 `null`、空字符串或纯空白时跳过该行。
  `[{"code":"001"},{"code":""},{"code":"003"}]` 只生成第 1、3 行的详情请求，`idx` 和逐行 `vals` 不重排。
  已覆盖多变量、`0`、`false`、全空、`url_join` 和普通业务模板。真实 GitHub 列表 30 行，
  21 行包含 PR 地址，生成的 21 条请求与原始行号、编号和地址逐条一致。
- [x] 89. 完整媒体地址优先直接解析，混合文本按完整链接提取，扩展名取最后一个路径段。
  已验证 `album.jpg/2026/front.png?size=500`、CDN 后缀、原始 `src`、CSS 和媒体类型过滤。
- [x] 90. `when` 的 `gt/gte/lt/lte` 比较保留整数精度。已验证 `9007199254740993 > 9007199254740992`、
  有符号和无符号边界，以及整数、浮点混合比较。

### P2

- [x] 91. `Response.follow()` 与丢弃请求体的 HTTP 重定向共用实体头清理逻辑。
  本地 HTTP 实测 POST 后跟随 GET 不携带原 `Content-Length`、`Content-Type`，保留 `Accept` 和适用 Cookie。
  已覆盖重定向后跟随、原请求不变及跨源限制。
- [x] 92. 模板短名 `{idx}`、`{topic}` 固定读取当前 Request 的 `vals`，不再被同名 `fields`、
  `binds` 遮蔽。业务字段使用显式的 `{fields.idx}`、`{binds.idx}`。普通业务变量的
  来源规则见第 124 项。
- [x] 93. Redis、MySQL、PostgreSQL 的 `next_requests(limit)` 统一受当前 Worker 的 `limit` 约束，
  实际领取数量为调用参数与 Worker limit 的较小值。已补三个后端的直接调用回归测试，`limit=1`
  时调用 `next_requests(4)` 只返回 1 条；Engine 和直接使用 Scheduler 的行为一致。

### P3

- [x] 94. Request 单键写入方法统一为 `with_val`、`with_kwarg`，保持一次设置一个键值并支持链式调用；
  Middleware Spec 增加 `.skip()`，与 `hook()`、`key()`、`order()`、`args()` 保持一致。未引入批量参数抽象。
- [x] 95. 中英文使用手册已区分 Rules 和代码模式的 topic 回退顺序，说明 `vals` 跨节点传递、
  `kwargs` 仅用于当前请求与响应。两份手册的示例检查均通过。

## 起始请求、重试与 Worker 接入复查

复查版本：halo-harbor 0.4.6、contrib 0.7.6、worker 0.5.6。

### P1

- [x] 96. 静态 Rules 与动态 Load 的起始 Request 复用普通请求的 `before_scheduler` 准入。
  批内去重，初始化重试复用已准备好的请求，`Scheduler::init` 成功后才写指纹。
  两条相同的东财起始地址都配置去重后，Memory 与 Redis Worker 均只抓取一次，返回 HTTP 200。
  起始准入发生在 Trace 创建前，被跳过的入口不计入执行阶段的 `trace_stats.dedup`。
- [x] 97. 每次抓取都从领取时的 Request 执行 `before_download`，退避和 `Retry-After` 后再次限速，
  不叠加上次改写。GitHub API 显式重试 404、`qps: 0.25` 时，两次抓取间隔从 1.978 秒变为 4.002 秒。
- [x] 98. `Message::validate()` 校验起始地址、`vals` 引用及请求头、Cookie、请求体模板，
  不在生产端创建 Request。实测缺少 `$vals.entry` 时校验和 Redis 入队均被拒绝，队列长度为 0；
  补齐参数后正常入队并消费。不改变 Worker 的 topic 回退和取走即消费语义。

### P2

- [x] 99. Ctrl-C / SIGTERM 停止读取新配置、发起新领取和重试失败的领取。等待已发出的领取返回，
  已领取的 Request 按原策略完成退避、重试、Item 提交和结算后退出。停机本身不归还或重新入队。
  有工作待完成时记录 INFO 日志。已覆盖重试成功和耗尽两种结果，并保留 #87 的配置错误归还规则。
  实测 Redis Worker 在 12 秒退避中收到 Ctrl-C 后完成一次重试，最终 404 只记一次失败，
  `requeue_count=0`。停机后新投递的配置保留到同 ID 重启，东财抓取返回 200。
- [x] 100. JSON 和 CSS 文本列的 `default: []` 不再覆盖已匹配行的空位。零行返回 `[]`，
  一行缺失保留 `[""]`，多行按原顺序保留。后续提取规则和真实列长校验不变。
  使用 GitHub API 实测三行均缺少 `nickname` 时，生成三个候选请求，`idx` 为 1、2、3，值均为 `""`。
- [x] 101. Request Edge 生成后续请求时逐行跳过非 HTTP(S) 链接，保留原始提取值、
  `idx` 和 `vals` 对齐关系，同页 Item 正常提交。已构造的 Request 批次仍严格校验。
  独立消费者实测 Rust 官网安全页正文的 35 个链接：跳过 8 个 `mailto:`，其余 27 个
  按原行号到达 `before_scheduler`，验收钩子在此停止跟进，列表页执行成功。
- [x] 102. Worker 只配置执行并发数 `concurrency`；单次领取上限统一由 Scheduler 的
  `.with_limit(n)?` 设置，默认 5。Engine 最多领取 `min(空闲并发数, scheduler.limit())` 条。
  已验证 Memory 直接领取上限，Redis、MySQL、PostgreSQL 首次注册取配置值，同 ID 重启
  以存储值为准，运行时由心跳同步。中英文手册中的 Worker 和自定义 Scheduler 示例已编译通过。

### P3

- [x] 103. Worker 通过 `runtime-tracing` 启用核心采样能力，`.with_tracing(...)` 透传给
  Runtime，不配置时关闭。应用负责安装和刷新 Reporter，普通日志、业务统计和 DSL 不变。
  独立消费者对同一网页实测：两次 HTTP 200，各写入一条 JSONL，默认关闭时无追踪记录，
  全量采样时生成 13 条，覆盖抓取、解析、Item 写入和调度结算。
- [x] 104. 移除 `Rules::with_load`，静态规则后再接动态来源时编译失败。
  反向调用 `.with_load(...).with_rules(...)` 保留启动校验。独立消费者实测 Redis 原消息
  仍在队列中，未创建 Trace 或 Request。
- [x] 105. 支持 `allow_url_pattern` 正则列表，例如
  `allow_url_pattern: ['^https://example\.com/detail/.+\.html$']`。仅作用于当前起始请求
  或 Request Edge，在 URL 补全、规范化后且去重前逐条匹配。未配置时不限制，
  配置时对包含查询参数和 fragment 的完整 URL 匹配，命中任一正则即放行，其余跳过，
  保留原行号与参数。无效正则在加载配置时报错。独立消费者使用 Redis Load、Scheduler、
  Worker 和 Redis Store 实测：Rust 官网安全页的 27 条网页候选链接中，26 条被过滤，
  第 34 行 Rust 手册链接抓取成功，写入 1 条包含原行号、标题和 URL 的 Item。

## 独立消费者复查（106 至 113）

### P1

- [x] 106. 同一节点的 `binds` 按依赖排序，DSL 和快照保持原结构。加载和恢复时处理
  pipeline 来源、`add.value`、`url_join.base_url` 和模板变量的引用，拒绝缺失引用和循环。
  独立消费者将 `link` 写在 `next_page` 之前，使用 Memory、Redis、MySQL、PostgreSQL
  分别抓取 GitHub 公开列表前两页，每种调度均向 Redis 写入 2 条 Item，页码与请求 URL 一致。
  MySQL 和 PostgreSQL 各 2 条 Request 全部为 done。
- [x] 107. Worker、contrib 的范围依赖可能解析到不匹配的核心版本。两个包均已精确锁定
  配套核心，Cargo 元数据和本地打包后的两份清单均验证为 `=0.4.7`。已发布的历史包不变。
- [x] 108. 静态 Rules 和动态 Load 在创建 Trace 前检查生效的 Request、Item 中间件注册；
  Spider 生命周期在启动时检查，跳过的实例无需注册。独立消费者实测：列表节点的 Item
  中间件拼错时 0 Trace、0 请求；修正后抓取 Rust 官网列表和详情，Redis 写入 1 条 Item。
  已验证动态 Load 跳过错误配置后继续处理下一条，不要求生产端注册实现。

### P2

- [x] 109. Item 字段规则统一由 `item.schema.fields` 声明。DSL 和 Rust 的内置 `validate`
  均不接受规则参数；无 Schema 的 Rust Item 直接放行，业务校验使用自定义中间件。
  独立消费者实测 Rust 官网：缺少必填 code 时 Request 完成，`items.validate` 增加 1，
  Redis 写入 0 条；`skip: true` 时写入 1 条。节点提取未命中时使用默认值或 `null`，
  不触发解析重试；选择器执行异常仍报错。已验证缺标题仅过滤当前 Item，其他结果正常提交。
- [x] 110. PostgreSQL 使用会话级设置。真实 PostgreSQL 17 默认隔离为 repeatable read，
  即使连接参数指定 serializable，Scheduler 注册事务实测为 read committed，独立连接仍为
  serializable。
- [x] 111. `allow_url_pattern` 加载时拒绝空串和纯空白，保留省略、空列表及显式 `.*`
  的原语义。起始请求和子请求均已覆盖，独立消费者确认错误包含 `allow_url_pattern[1]`。

### P3

- [x] 112. 只通过 Scheduler 的 `.with_modes(...)?` 配置可领取的抓取模式。默认 HTTP，
  重复模式去重，空列表立即报错。独立消费者实测 Memory、Redis、MySQL 和 PostgreSQL：
  同一队列内默认实例只领取 HTTP，显式配置两次 Browser 的实例只领取 Browser，结算后均无待处理请求。
  真实 Chrome 的混合抓取测试通过。附件下载配置不变。
- [x] 113. 保留 Rust 1.97.0 的完整检查，增加独立 stable Clippy 任务。
  本地 Rust 1.101.0 全工作区全特性 Clippy 通过，工作流已解析检查，尚未推送执行。

## 独立消费者复查（114 至 121）

### P1

- [x] 114. 内置附件下载器在发送、检查响应状态、读取响应体失败时从错误中移除 URL。
  独立消费者请求带签名参数的真实 404 地址，只返回 HTTP 状态和原因，媒体 URL 不变。
- [x] 115. DSL 加载和 Rust Item 执行前均检查挂载对象。Item 节点拒绝 `rate_limit`
  和 Request 去重参数；启用去重须指定 `before_item` 和 `$item.*`。已覆盖省略 hook、
  错误 hook、正常 Item 去重、自定义中间件和跳过实例。
- [x] 116. `each` 的 `$item` 映射支持嵌套字段、数组下标和带点键名，加载时拒绝多值路径。
  每行独立取值，缺失或 `null` 省略字段，不回退到页面值。独立消费者从 crates.io 抓取
  `halo-harbor` 0.4.8、0.4.7，Redis Store 中两条记录的 `login` 均为 `halo-space`。

### P2

- [x] 117. Redis 同批按 `trace_id` 只传输、解析一次 Trace 快照，不跨批缓存。
  快照增大 64 KiB，实测一次领取 5 条同 Trace 请求的额外传输从 327,745 字节降至
  65,539 字节，与领取 1 条相同。混合批次中损坏的快照不影响其他 Trace 结算。
- [x] 118. `before_item.download` 只保留一个实例。DSL 和 Rust 均拒绝带 `key` 的配置，
  包括 `skip: true`。独立消费者请求真实 404 附件，重试设为 0 时，默认和调整 `order`
  均调用下载器 1 次，跳过时 0 次。三种有效配置各写入 1 条 JSONL，均保留原始媒体地址。
- [x] 119. 同一父 Request 本次执行中，解析重试跳过已成功入队的相同子请求，不重复统计。
  真实请求 crates.io，使用 Redis Scheduler 和 Redis Store，分别开关去重，各跑两轮。
  每轮父请求解析 2 次，详情请求只进入 `before_scheduler` 1 次，
  `detail.total=1, detail.done=1, detail.dedup=0`，写入 2 条 Item。
- [x] 120. 起始链接被 `allow_url_pattern` 过滤时，在创建 Trace 的同一事务中按目标节点
  记录 `total` 和 `filter`。Memory、Redis、MySQL、PostgreSQL 实测两条均被过滤为
  `total=2, filter=2`，一条放行并执行成功为 `total=2, done=1, filter=1`。重复初始化不重计。

### P3

- [x] 121. 已领取的 Request 用 `Payload::processing` 确认、续租或归还，用 `Payload::done`
  和 `Payload::failed` 结算。构造时读取 `leased_by` 和领取版本，Scheduler 仍独立校验执行权。
  独立消费者直连 Redis 验证：归还后重新领取，版本从 1 变为 2，旧版本结算被拒绝，
  新版本成功结算；另一条请求失败结算。两条记录的执行者均为实际领取的 Worker。

## 消费者验收：重试、请求继承与统计

### P1

- [x] 122. 同一父请求内，解析重试只跳过 Store 成功接收的 Item ID。回归覆盖混合批次、
  整批跳过和重试修正。独立消费者请求 crates.io，`code-42` 首次被过滤，补齐标题后
  JSONL 写入 1 条，已成功的记录没有重复写入。
- [x] 123. 同源 `response.follow()` 移除 Range 和条件头，保留普通同源请求头且不改变
  父请求。实测 crates.io 分段请求返回 206、32 字节，跟随和直接请求另一资源均返回
  200、362556 字节，内容逐字节一致。

### P2

- [x] 124. 起始和后续 Request 的请求头、Cookie 和请求体模板必须明确业务变量来源：
  `{vals.code}` 取当前行，`{fields.code}` 和 `{binds.code}` 分别取完整字段和绑定结果。
  配置校验拒绝 `{code}`，保留系统短名 `{idx}`、`{topic}`；`binds.template` 的局部变量不变。
  独立消费者用 crates.io 真实版本列表验证：`0.4.10`、`0.4.9` 生成的两条请求在入队前
  URL、请求头和 JSON 请求体逐行对应。
- [x] 125. 同一父 Request 本次执行内，解析重试允许未入队的子请求再次尝试；
  同一输出只计最后一次跳过的原因，成功入队后不再统计先前的跳过。独立消费者请求
  crates.io 并使用 Redis Scheduler 和 Store，父请求分别解析 1 次和 2 次，两条相同详情
  链接均为 `total=2、done=1、dedup=1`，每组列表和详情各写入 1 条 Item。
- [x] 126. 静态 DSL 和 Load 在初始化 Trace 时合并 URL 规则与 `before_scheduler` 的
  起始过滤、去重、校验统计，空批次也记录，重复初始化不重计。Memory 覆盖全跳过和冲突；
  Redis、MySQL、PostgreSQL 各实测两轮，每轮 `total=4, done=1, filter=2, dedup=1`。
- [x] 127. 同一 Engine 的静态 DSL、动态 Load、Trace 恢复和 Item 校验按 `SchemaKey`
  复用 Validator。LRU 最多保留 256 份，淘汰不影响在途 Item，未命中时按原 Schema 重新准备。
  实测 Redis Load、Scheduler 和 Store：暂停 crates.io 真实 Item 的校验，加载另外 256 份
  不同 Schema 后恢复，原 Item 仍写入 `0.4.10`，`items.done=1、items.validate=0`。

### P3

- [x] 128. `halo::harbor::Payload` 可以直接导入。公共接口测试和两份手册的自定义
  Scheduler 示例均已通过编译。
- [x] 129. 两份使用手册均补齐 SQL Scheduler 的 Worker ID、host、version 和依赖配置。
  从中文手册提取构造代码，分别连接 MySQL 9.7.1 和 PostgreSQL 17，完成真实请求和统计写入。

## 框架能力对照（130 至 141）

状态：待逐项讨论。以下为能力缺口和验收目标，不代表已确定的 DSL 或公开接口。

### P1

- [x] 130. Browser 滚动按需产出首屏和每轮完整 DOM，HTTP 只产出一条响应。复用原节点、
  中间件和重试，父 Request 只结算一次。不采集后台接口，不缓存历史 DOM。
  `scroll.key` 使用当前节点的 `$fields.xxx` 或 `$binds.xxx`，仅保留本次抓取见过的业务标识；
  省略时按高度判断。真实 Chrome 固定高度列表 `A → B → A → C → B → A` 于第 5 次滚动后停止。
  两个独立父请求共处理 12 份渲染结果，调度完成数为 2。提前结束滚动后会话可复用，临时
  Cookie 已恢复。取消正在等待同一会话的流后，不再发起迟到的页面访问（实测 3 次访问降为
  预期的 2 次）。Chrome 12 项及东财 CSS/XPath、列表与概况、完整抓取图 3 项均通过。
- [x] 132. Rules 单节点调试。`preview(request)` 只抓当前节点，`preview_response(response)`
  直接解析已有响应。复用现有规则，返回 `fields`、`binds`、`when` 判断、候选 Request、
  Item 和校验错误。依赖失败只影响相关结果，不写队列、去重指纹和 Store。
  `matches` 按字段记录实际执行的 CSS、XPath、JSON、Regex 和 AI 选择器、命中数及回退顺序。
  仅 CSS Healing 执行时记录最高相似度和阈值，低于阈值的分数也可查看。
  独立消费者用 GitHub API 串联 serde #3142 两个节点，均返回 200；绑定计算失败时仍保留
  标题和编号，复用 Response 结果一致。同一 Engine 调试后仍能正式处理列表和详情请求。
- [x] 133. 自适应限速。只在 `adaptive: true` 时启用，`min_qps` 默认取配置上限的 10%。
  每轮 429 只减半一次，达到下限仍递增轮次。429、503 的有效 `Retry-After` 可延长整组暂停；
  503 不降速，网络耗时不作为降速信号。恢复须满 10 秒且至少成功 3 次，每次加上限的 10%。
  独立消费者访问 httpbingo.org 的 429 接口，关闭重试退避时，Memory 和 Redis 均从 2 降到
  1 QPS，重试等待约 1 秒。Memory 实测两次成功后放行间隔 1001 ms，第三次后为 835 ms。
  两个 Engine 共享真实 Redis，受控 HTTP 并发响应下实测 `100 → 50 → 30 → 30`，
  503 暂停 1 秒后恢复窗口重新计时，第三次成功后升到 40 QPS。其他分组独立。

### P2

- [x] 137. Browser 资源过滤。起始和后续 Request 可分别配置 `block_resources`，只按
  `image`、`font`、`media`、`stylesheet` 过滤，默认全部放行。HTTP 不接受此配置。
  不影响登录和 Item 附件下载。Chrome 159 同一会话依次屏蔽四类、只屏蔽图片和不屏蔽，
  本地服务分别收到 0、3、4 类可选资源。主文档、脚本、XHR 和 Fetch 每次均请求一次，
  页面正常渲染，SessionStorage 连续计数，未发生跨请求误拦。
- [x] 138. XPath 提取。`kind: xpath` 用 `parsec-xpath` 借用 CSS 的 DOM，在首次执行时创建
  当前页索引。支持元素文本、直接文本、属性、标量、空值回退、配置校验及单节点调试。
  多行对齐时选每行都存在的元素，空单元格保留位置；缺失的属性不产生 XPath 节点。
  Harbor CSS 对位置选择器逐节点匹配，避免 `scrape-core 0.2.9` 共享位置缓存串值，
  普通选择器仍批量执行。东财 002910 三页存档和重新发起的三次 HTTP 200 响应分别通过
  22 组逐值、逐序对照。概况 10 行，主页 12 个首列表头、10 条持仓，净值页仅返回模板。
  在线回归：`cargo test -p halo-harbor --test eastmoney_funds -- --ignored --exact eastmoney_css_and_xpath_match_the_same_fund_rows`。

### P3

- [ ] 141. 外围工具和输出扩展。分别评估 MCP、正文 Markdown 提取，以及通过现有
  `Store` 接入数据库、对象存储和 CSV 等格式；各项独立确认，不强制引入依赖。

其他对照项（待评估，未排期）：代理轮换、按域名并发控制、robots.txt、Sitemap 和数据源模板、
链接提取范围与排除规则、相似元素查找、流式输出、浏览器页面交互、运行指标和告警、
Redis Cluster 适配及可重复的性能基准。

## 逐行提取与单节点调试复查

### P1

- [x] 142. `when` 按需解析条件依赖并对 `all`、`any` 短路；仅为命中的分支计算输出。
  同一行共用字段、绑定和 AI 结果，未命中详情不影响同一行的列表 Item、页面翻页或独立节点。
  已验证独立消费者抓取 crates.io 真实版本列表，两条详情均跳过，父请求 `done=1、failed=0`，
  JSONL 写入 `0.4.14` 和 `0.4.13` 两条记录。
- [x] 143. 已删除 `binds.template` 的数组展开和多列对齐。模板只渲染一个值，数组和对象
  直接报错并指向 `each` 和 `$item`。Request、Item 均由边上的 `each` 逐行生成。
  已验证空编号不生成残缺 URL，后续行的标题、`idx` 和请求头保持对应，`0`、`false` 均有效。
- [x] 144. 东财每日任务原本只按 URL 永久去重，次日 150 条详情指纹全部重复。
  已去掉概况、持仓、行业三条边的默认永久去重，历史任务和 X 的去重规则不变。
  同一份真实榜单在首次、同日重跑、次日三个 Trace 中均生成每只基金的三条详情请求；
  已验证手册可选的 `$vals.business_date` 与 URL 组合指纹同日相同、次日不同。

### P2

- [x] 145. `kind: json` 仅在没有 `from` 时解析响应正文。`from` 直接传递原值，不再对字符串
  做二次解码。已验证前导零、数字和布尔样式文本、内嵌 JSON 文本保持字符串，原生数字和布尔值保留类型。
  独立消费者从 crates.io 抓取 `0.4.14`、`0.4.13`，经 `$item` 和 `$fields` 传递后写入 JSONL，
  版本号与原值一致，下载次数和 `yanked` 的类型正确。
- [x] 146. Rules 的 `error_selector` 仅重试出错的选择器，各行、各选择器和 `error_parse`
  独立计数。未命中走备用选择器或默认值。耗尽后只通知一次，不再触发整页解析重试。
  后续解析失败按 `error_parse` 从头解析当前 Response，不跨次缓存字段或 AI 结果。
  已验证依赖 A 成功、B 失败再成功只调用 A、B、B；后续 Item 回调报错时再次执行 A、B、B，
  页面只抓取一次。单节点调试不重试，Item 校验过滤和 Scheduler 重新入队规则不变。
- [x] 147. 单节点调试的 `matches` 和 `errors` 已标明 `each` 来源和从 1 开始的原始 `row`。
  已验证跳过前面的行后，选择器、绑定、请求构造、中间件和 Item 校验仍能定位原行。
  `index` 仍表示选择器、边或输出位置；共享页面字段不标行号，行来源解析失败只标 `each`。

## 请求分支与逐行输出复查

### P1

- [x] 148. 未命中的详情分支不再把共享字段从字符串变成数组。字段类型由选择器和自身配置
  决定，仅由 `each` 展开多行。共享模板有空字符串变量时保留列表文本，跳过不完整的链接。
  独立消费者实测 crates.io 版本列表：固定地址和引用版本号的模板都写入一条 JSONL，
  `version` 均为字符串 `"0.4.14"`，无校验失败，未生成详情请求。
- [x] 149. 先判断 `when`、解析目标地址并检查 `allow_url_pattern`，通过后才求值
  `vals`、请求头等依赖。空链接、无效协议不触发详情参数求值，正则过滤单独计数，行号不重排。
  独立消费者实测东财 002910 基本概况：条件不满足和地址被过滤两组都未运行详情专用的
  JSON 选择器，均写入一条含正确基金标题的 JSONL，列表请求无失败。

### P2

- [x] 151. 选择器重试耗尽后，正式运行和单节点调试都按字段作用域报告 `each` 来源和
  从 1 开始的原始 `row`，过滤不重排。页面级字段即使在行内首次求值，也不附加行信息。
  东财 002910 基本概况实测：10 行中仅处理第 6 行，故意让备用 XPath 转数字失败，
  预览、`error_selector` 和调度器均定位到 `each=$fields.rows row=6 field=price selectors[1]`，
  重试耗尽只通知一次。
- [x] 152. 中英文使用手册统一按行示例：`each` 指定遍历来源，`$item` 表示当前行，
  `request.vals` 的其他数组完整传递，不要求等长。直接运行两份手册的 YAML，2、1、0 行
  分别生成 2、1、0 条详情请求，每条都保留全部 3 个标签。东财实际返回 6 条行情，
  逐行生成 6 条 Item，代码、名称和总数与响应一致。

## 任务执行追踪

- [x] 153. 在 Rust 应用启动时统一配置追踪，不在任务 YAML 里加追踪开关或服务地址。
  按 `task_id`、`trace_id` 查看某一轮运行中各节点的
  执行路径和产出。可以从父 Request 找到生成的子 Request 和 Item，区分分支未命中、
  过滤、去重、重试、实际入队和 Store 提交结果。跨 Worker 仍能关联，滚动和重试可区分。
  用业务 `trace_id` 派生运行期 Trace ID。只增加可选的 `parent_span_id` 随 Request Snapshot
  传递。初始化时统一采样，后续按是否有父 Span 继承决定，不按 Worker 或 version 重新采样。
  父子 Request 的业务 ID 在入队 span 记录。重新入队或离线回收保留原父上下文，每次领取
  单独记录执行。不改变 Scheduler 公共接口，不参与业务去重、请求 ID 生成或幂等判断，
  不放入 DSL 或 `vals`，不向目标网站发送。追踪异常不影响抓取。
  每份实际返回的 Response 正文脱敏后直接随对应的 `downloader.fetch` span 上报，不另建
  正文存储，不用于缓存或回放。HTTP 记录响应正文，Browser 按首屏及每次滚动分别记录 DOM。
  抓取重试区分每次实际返回的响应；重试解析同一份响应时不重复记录正文。
  抓取沿用 Request 的 `max_body_bytes` 和现有下载器限制，不增加追踪专用的正文大小配置。
  按原始正文的字节数判断：不超过 1 MiB 时上报脱敏后的全文，超过时只上报脱敏后的
  前 2 KiB，按完整字符截断，并标明原始字节数和是否截断。解析仍使用原始响应。
  上报前统一对请求头、URL、`vals`、正文、字段、绑定、Item、中间件参数和错误信息脱敏。
  密码和短凭据全隐藏，Cookie 只留名称，长 Token 和 API Key 只显示首尾各 4 个字符。
  用 Rust `with_sensitive_fields` 全局追加业务敏感字段，不可关闭内置规则。JSON 递归处理，
  HTML 和文本处理敏感字段及已知凭据。先脱敏再截断；无法可靠脱敏时只上报元信息，
  不修改原始抓取、解析或存储数据。
  初始化完成即结束 `crawler.init`，子请求独立上报。由追踪服务按已收到 Span 的最早开始和
  最晚结束计算观测耗时，不据此判断任务终态。应用指定 OTLP 服务地址和服务名称，或使用
  自有 Reporter。追踪服务负责接收大小限制、访问权限与保留期。
  验收：独立消费者通过 Redis Load 提交东财任务，Worker A 全量采样，通过 OTLP/gRPC
  上报列表抓取后退出。Worker B 初始采样率为 0，通过 OTLP/HTTP 继续抓取两条 Browser
  详情。Jaeger 中 44 个 Span 同属一个 Trace，只有一个根，无断开的父引用，三份响应
  均有正文，未出现测试密码或自定义敏感值。Redis Store 中 `002910`、`005628`
  分别保留排名和概况，共 4 条。调度器回归覆盖重复入队、失败重领及离线回收。

## 外部验收测试

状态：已确认

默认 Workspace 测试必须保持确定性，不依赖网络、ChromeDriver、Redis、MySQL、账号、Cookie 或 Token。当前 Workspace 测试和 Clippy 已通过。

以下测试作为独立外部验收测试维护，不阻塞默认测试和 Crates 发布：

- EastMoney 真实网络测试；
- X 真实页面测试；
- X 账号接口测试；
- Browser + ChromeDriver 测试；
- 部分真实 HTTP 测试。

外部验收测试通过显式命令或环境开关运行，只用于验证真实服务、浏览器和外部存储的兼容性。
