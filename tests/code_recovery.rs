use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use halo::harbor::scheduler::{Init, Scheduler};
use halo::harbor::{downloader, engine, net, payload};

struct Download;

impl downloader::Download for Download {
    async fn open(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    fn fetch(
        &self,
        request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        futures_util::stream::once(async move {
            let mut response = net::Response::new(request, net::StatusCode(200), Bytes::new());
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}

#[macros::harbor]
struct RecoverySpider {
    calls: Arc<AtomicUsize>,
}

#[macros::harbor]
impl RecoverySpider {
    fn name(&self) -> &str {
        "code-recovery"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        Ok(())
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }

    async fn detail(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

async fn traced_request(scheduler: &halo::harbor::Memory, node: &str) -> net::Request {
    scheduler
        .init(
            "trace-existing".to_string(),
            halo::harbor::trace::Snapshot::code("task-existing"),
            Vec::new(),
        )
        .await
        .unwrap();
    let mut request = net::Request::new("https://example.com/detail").unwrap();
    request.task_id = "task-existing".to_string();
    request.trace_id = "trace-existing".to_string();
    request = request.with_node(node.to_string());
    scheduler
        .push(payload::Payload::new().requests(vec![request.clone()]))
        .await
        .unwrap();
    request
}

#[tokio::test]
async fn released_code_request_resolves_its_stable_node_again() {
    let scheduler = halo::harbor::Memory::new();
    traced_request(&scheduler, "detail").await;
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let release = payload::Payload::processing(&claimed);
    scheduler.release(&release).await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut runtime = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(Download)
        .with_spider(RecoverySpider::new(calls.clone()))
        .build();

    runtime.idle().await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.scheduler().done_len(), 1);
}

#[tokio::test]
async fn missing_code_node_uses_request_failure_settlement() {
    let scheduler = halo::harbor::Memory::new();
    traced_request(&scheduler, "missing").await;
    let mut runtime = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(Download)
        .with_spider(RecoverySpider::new(Arc::new(AtomicUsize::new(0))))
        .build();

    runtime.idle().await.unwrap();

    assert_eq!(runtime.scheduler().done_len(), 0);
    assert_eq!(runtime.scheduler().failed_len(), 1);
    assert!(
        runtime
            .scheduler()
            .errors()
            .iter()
            .any(|error| error.contains("code node is not registered"))
    );
}
