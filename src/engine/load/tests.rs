use super::*;
use std::collections::VecDeque;
use std::sync::Mutex;

pub(crate) struct Queue(Mutex<VecDeque<Message>>);
impl Queue {
    pub(crate) fn new(values: impl IntoIterator<Item = Message>) -> Self {
        Self(Mutex::new(values.into_iter().collect()))
    }
}
impl Load for Queue {
    fn load<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<Option<Message>, crate::load::Error>> + Send + 'a>,
    > {
        Box::pin(async move { Ok(self.0.lock().unwrap().pop_front()) })
    }
}

pub(crate) fn message(id: &str) -> Message {
    let config = crate::config::Config::from_yaml(
        r#"
spider: {name: books, start: [{node: index, url: "https://example.com/books"}]}
graph: {nodes: {index: {}}, edges: []}
"#,
    )
    .unwrap();
    Message::new("task", id, crate::trace::Snapshot::rules("task", config))
}

#[tokio::test]
async fn shutdown_finishes_the_current_init_without_reading_again() {
    let queue = Arc::new(Queue::new([message("one"), message("two")]));
    let (stop, stopped) = oneshot::channel();
    let (started, mut ready) = tokio::sync::mpsc::channel(1);
    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = finished.clone();
    let task = tokio::spawn(consume(queue.clone(), stopped, move |msg| {
        let started = started.clone();
        let done = done.clone();
        async move {
            let mut attempts = 0;
            retry(&msg, || {
                attempts += 1;
                if attempts == 1 {
                    started.try_send(()).unwrap();
                    std::future::ready(Err(scheduler::Error::Unavailable("busy".into())))
                } else {
                    done.store(true, std::sync::atomic::Ordering::SeqCst);
                    std::future::ready(Ok(()))
                }
            })
            .await
            .unwrap();
        }
    }));
    ready.recv().await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap();
    assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(queue.load().await.unwrap().unwrap().trace_id, "two");
}

#[tokio::test]
async fn init_reports_real_attempts() {
    let msg = message("one");
    let (attempts, _) = retry(&msg, || {
        std::future::ready(Err(scheduler::Error::Message("invalid".into())))
    })
    .await
    .unwrap_err();
    assert_eq!(attempts, 1);
    let (attempts, _) = retry(&msg, || {
        std::future::ready(Err(scheduler::Error::Unavailable("busy".into())))
    })
    .await
    .unwrap_err();
    assert_eq!(attempts, 5);
}

#[tokio::test]
async fn shutdown_cancels_an_empty_queue_wait() {
    struct Waiting;
    impl Load for Waiting {
        fn load<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<Option<Message>, crate::load::Error>> + Send + 'a>,
        > {
            Box::pin(std::future::pending())
        }
    }
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(consume(Arc::new(Waiting), stopped, |_| async { panic!() }));
    tokio::task::yield_now().await;
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}
