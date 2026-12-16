use std::env;

use halo::harbor::{config::Config, load::Message, trace::Snapshot};
use halo_harbor_contrib::load::redis::Redis;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = env::var("HARBOR_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let queue = Redis::new(url, "harbor:task-config")?;

    // Keep the task ID stable and generate a new trace for every submission.
    let rules = Config::from_yaml(include_str!("../../rules-worker.yaml"))?;
    let task = rules.spider.name.clone();
    let trace = rules.next_trace_id();
    let snapshot = Snapshot::rules(&task, rules);
    queue.push(&Message::new(&task, &trace, snapshot)).await?;
    println!("Submitted task={task} trace={trace}");
    Ok(())
}
