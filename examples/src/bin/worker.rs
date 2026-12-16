use std::env;

use halo::harbor::net;
use halo_harbor_contrib::load::redis::Redis as RedisLoad;
use halo_harbor_contrib::scheduler::redis::Redis;
use worker::{Config, Engine};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Show validation and scheduler initialization failures for consumed messages.
    tracing_subscriber::fmt().init();
    let redis_url =
        env::var("HARBOR_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let worker_id =
        env::var("HARBOR_WORKER_ID").unwrap_or_else(|_| "worker-example-01".to_string());
    let worker_host = env::var("HARBOR_WORKER_HOST").unwrap_or_else(|_| "localhost".to_string());

    let config = Config::default();
    let scheduler = Redis::new(redis_url.clone())?
        .with_namespace("harbor")?
        .with_worker_id(worker_id)?
        .with_worker_host(worker_host)?
        .with_worker_version(env!("CARGO_PKG_VERSION"))?
        .with_modes([net::Mode::Http])?;
    // The producer in submit.rs writes one complete Rules configuration per run.
    let load = RedisLoad::new(redis_url, "harbor:task-config")?;

    Engine::new(config)
        .with_scheduler(scheduler)
        .with_load(load)
        .run()
        .await?;
    Ok(())
}
