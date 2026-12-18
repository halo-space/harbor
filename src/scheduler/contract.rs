use std::future::Future;

use crate::{payload, trace};

pub trait Scheduler: Send + Sync {
    /// 当前实现的租约恢复和续租策略；不需要租约的实现返回 `None`。
    fn lease(&self) -> Option<crate::scheduler::Lease> {
        None
    }

    /// Returns the current upper bound for one claim and its local execution window.
    ///
    /// Backends without a remotely mutable Worker limit keep the Engine-provided value.
    /// A control-plane-backed backend may replace it after a heartbeat without changing the
    /// Engine or the Request contract.
    fn claim_limit(&self, configured: usize) -> usize {
        configured
    }

    /// 打开调度器持有的连接、存储或运行期资源。
    /// `concurrency` 是本次 Engine 运行冻结后的 Request 并发数。
    fn open(
        &self,
        concurrency: usize,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 关闭调度器资源；不改变已经结算的 Request 语义。
    fn close(&self) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 提交本轮解析产生的 Request，只消费 `payload.requests`。
    /// 每个 Request 必须已经绑定非空的 `task_id` 和 `trace_id`。
    /// 相同 ID 与初始 Snapshot 的重放是 no-op；任一 Snapshot 冲突必须整批失败。
    fn push(
        &self,
        payload: payload::Payload,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 读取当前运行不可变的 Trace Snapshot；不存在时返回 `None`。
    fn trace(
        &self,
        trace_id: &str,
    ) -> impl Future<Output = Result<Option<trace::Snapshot>, crate::scheduler::Error>> + Send;

    /// 按 Scheduler 自己持有的 Worker 身份和能力领取并恢复下一批可执行 Request。
    /// 持久化调度排除该 Request 失败过的 Worker ID，只有一个 Worker 时也不例外。
    /// 进程内 Memory 只有 `local` 一个执行者，允许它重新领取。
    /// `limit` 是本次最多领取条数。
    fn next_requests(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<crate::net::Request>, crate::scheduler::Error>> + Send;

    /// 判断能力范围内是否仍有执行中的请求，或当前 Worker 有资格处理的排队请求（含延迟请求）。
    fn has_pending_requests(
        &self,
    ) -> impl Future<Output = Result<bool, crate::scheduler::Error>> + Send;

    /// 确认 Engine 已接受当前领取的 Request。
    fn ack(
        &self,
        payload: &payload::Payload,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 主动归还当前 Request 执行权，不记录执行失败，也不增加 `requeue_count`。
    fn release(
        &self,
        payload: &payload::Payload,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 续租已经确认且仍由当前 Worker 持有的 Request。
    fn refresh_lease(
        &self,
        payload: &payload::Payload,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 回收已经标记为 offline 的 Worker 持有的 Request。
    ///
    /// `lease_time` 只用于租约校验和续租，不会单独触发回收。调用方必须先完成
    /// Worker 的 offline 状态更新；不支持持久化 Worker 状态的 Scheduler 保持默认错误。
    fn recover_worker(
        &self,
        worker_id: &str,
    ) -> impl Future<Output = Result<usize, crate::scheduler::Error>> + Send {
        let _ = worker_id;
        async {
            Err(crate::scheduler::Error::Message(
                "explicit offline Worker recovery is not supported by this Scheduler".to_string(),
            ))
        }
    }

    /// 成功结算当前 Request 和统计。
    fn success(
        &self,
        payload: &payload::Payload,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;

    /// 按 `requeue_limit` 结算失败。仍有额度时重新入队，不因暂时没有合适的 Worker 提前终止。
    fn failure(
        &self,
        payload: &payload::Payload,
    ) -> impl Future<Output = Result<(), crate::scheduler::Error>> + Send;
}
