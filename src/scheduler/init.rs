use std::future::Future;

use crate::{net, scheduler, trace};

pub trait Init: scheduler::Scheduler {
    /// 当前 Engine 启动是否负责创建本地运行种子。
    fn initializes_run(&self) -> bool {
        false
    }

    /// 原子保存一份 Trace Snapshot 及调用方提供的初始 Request 批次。
    /// 每个初始 Request 必须已经绑定该 Trace 的非空 `task_id` 和 `trace_id`。
    /// 序列化前读取 `snapshot.initial_stats()`，在同一事务写入起始过滤、去重和校验统计。
    /// 即使没有初始 Request，也必须保存 Trace Snapshot 和这份统计。
    fn init(
        &self,
        trace_id: String,
        snapshot: trace::Snapshot,
        requests: Vec<net::Request>,
    ) -> impl Future<Output = Result<(), scheduler::Error>> + Send;
}
