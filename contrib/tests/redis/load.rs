use std::time::Duration;

use halo_harbor_contrib::load::redis::Redis;
use harbor::config::Config;
use harbor::load::{Load, Message};
use harbor::trace::Snapshot;
use redis::AsyncCommands;

use super::server::{Handle, namespace};

#[tokio::test]
async fn missing_start_parameters_are_rejected_before_enqueue() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let key = format!("{}:configs", namespace("load-params"));
    let queue = Redis::new(server.url(), &key).unwrap();
    let config = Config::from_yaml(
        r#"
spider:
  name: books
  start:
    - node: index
      url: {from: "$vals.entry"}
graph: {nodes: {index: {}}}
"#,
    )
    .unwrap();
    let mut message = Message::new("books", "trace-1", Snapshot::rules("books", config));
    assert!(
        queue
            .push(&message)
            .await
            .unwrap_err()
            .to_string()
            .contains("$vals.entry")
    );
    let mut connection = server.connection().await;
    assert_eq!(connection.llen::<_, usize>(&key).await.unwrap(), 0);

    message
        .snapshot
        .params
        .insert("entry".into(), "https://example.com/books".into());
    queue.push(&message).await.unwrap();
    assert_eq!(connection.llen::<_, usize>(&key).await.unwrap(), 1);
    let loaded = queue.load().await.unwrap().unwrap();
    assert_eq!(loaded.snapshot.params, message.snapshot.params);
    assert_eq!(connection.llen::<_, usize>(&key).await.unwrap(), 0);
}

#[tokio::test]
async fn load_consumes_one_configuration_through_the_worker_contract() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let namespace = namespace("load");
    let key = format!("{namespace}:configs");
    let queue = Redis::new(server.url(), &key).unwrap();
    let config = Config::from_yaml(
        "spider: {name: books, start: [{node: index, url: 'https://example.com'}]}\n\
         graph: {nodes: {index: {}}, edges: []}",
    )
    .unwrap();
    let message = Message::new("books", "trace-1", Snapshot::rules("books", config));
    queue.push(&message).await.unwrap();

    let source: &dyn Load = &queue;
    let loaded = tokio::time::timeout(Duration::from_secs(3), source.load())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    loaded.validate().unwrap();
    assert_eq!(loaded.trace_id, message.trace_id);
    let remaining: usize = server.connection().await.llen(&key).await.unwrap();
    assert_eq!(remaining, 0);
}
