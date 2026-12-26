use std::collections::HashMap;
use std::sync::Arc;

use harbor::{net, payload, scheduler, trace};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::Redis;
use super::error::{message, redis as redis_error};
use super::key;
use super::validate;

const RECOVERY_BATCH: usize = 128;
const HTTP: &str = "http";
const BROWSER: &str = "browser";

#[derive(Clone, Default, Eq, PartialEq)]
struct Position {
    revision: String,
    member: String,
}

#[derive(Clone, Default, Eq, PartialEq)]
pub(super) struct Cursor {
    http: Position,
    browser: Position,
}

impl Cursor {
    fn has_member(&self) -> bool {
        !self.http.member.is_empty() || !self.browser.member.is_empty()
    }
}

pub(super) async fn has_processing(
    connection: &mut redis::aio::ConnectionManager,
    keys: &key::Keys,
    worker_id: &str,
) -> Result<bool, scheduler::Error> {
    for mode in [HTTP, BROWSER] {
        let mut cursor = 0;
        loop {
            let (next, segments) = processing(connection, keys, worker_id, mode, cursor).await?;
            if !segments.is_empty() {
                return Ok(true);
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
    }
    Ok(false)
}

// Scan by cursor so removing recovered members doesn't shift a positional offset.
async fn processing(
    connection: &mut redis::aio::ConnectionManager,
    keys: &key::Keys,
    worker_id: &str,
    mode: &str,
    cursor: u64,
) -> Result<(u64, Vec<String>), scheduler::Error> {
    let mut segments = Vec::new();
    let (next, members): (u64, Vec<(String, f64)>) = redis::cmd("ZSCAN")
        .arg(keys.processing(mode))
        .arg(cursor)
        .arg("COUNT")
        .arg(RECOVERY_BATCH)
        .query_async(&mut *connection)
        .await
        .map_err(redis_error)?;

    // COUNT is a hint. Cap the pipeline even for compact sorted sets.
    for batch in members.chunks(RECOVERY_BATCH) {
        let mut pipeline = redis::pipe();
        for (segment, _) in batch {
            pipeline
                .cmd("HMGET")
                .arg(keys.request_segment(segment))
                .arg(&["state", "leased_by"]);
        }
        let owners: Vec<(Option<String>, Option<String>)> = pipeline
            .query_async(&mut *connection)
            .await
            .map_err(redis_error)?;
        for ((segment, _), (state, owner)) in batch.iter().zip(owners) {
            if state.as_deref() == Some("1") && owner.as_deref() == Some(worker_id) {
                segments.push(segment.clone());
            }
        }
    }
    Ok((next, segments))
}

fn mode(value: &net::Mode) -> &'static str {
    match value {
        net::Mode::Http => HTTP,
        net::Mode::Browser => BROWSER,
    }
}

fn parse_mode(value: &str) -> Result<net::Mode, scheduler::Error> {
    match value {
        HTTP => Ok(net::Mode::Http),
        BROWSER => Ok(net::Mode::Browser),
        value => Err(scheduler::Error::Message(format!(
            "stored Request has invalid mode: {value}"
        ))),
    }
}

#[derive(Serialize)]
struct Queued {
    segment: String,
    id: String,
    task_id: String,
    trace_id: String,
    node: String,
    mode: String,
    priority: i32,
    next_time: String,
    version: String,
    requeue_count: i32,
    requeue_limit: i32,
    snapshot: String,
    snapshot_hash: String,
}

// claim.lua returns the two scan positions, completion flag, requests and unique trace bytes.
type ClaimReply = (
    String,
    String,
    String,
    String,
    i64,
    Vec<String>,
    HashMap<String, Vec<u8>>,
);

#[derive(Deserialize)]
struct Claimed {
    id: String,
    task_id: String,
    trace_id: String,
    node: String,
    mode: String,
    priority: i32,
    next_time: String,
    version: String,
    requeue_count: i32,
    requeue_limit: i32,
    leased_by: String,
    lease_time: String,
    snapshot: String,
    snapshot_hash: String,
    #[serde(default)]
    failed_workers: Vec<String>,
}

struct RecoverOptions {
    requeue_limit: Option<i32>,
    require_offline: bool,
}

enum RestoreFailure {
    Request {
        segment: String,
        version: String,
        id: String,
        message: String,
        requeue_limit: Option<i32>,
    },
}

impl Redis {
    fn stored(request: net::Request) -> Result<Queued, scheduler::Error> {
        let snapshot =
            net::request::Snapshot::try_from(request).map_err(scheduler::Error::Message)?;
        let snapshot_hash = snapshot
            .hash()
            .map_err(|error| scheduler::Error::Message(error.to_string()))?;
        let id = snapshot.id.clone();
        Ok(Queued {
            segment: key::segment(&id),
            id,
            task_id: snapshot.task_id.clone(),
            trace_id: snapshot.trace_id.clone(),
            node: snapshot.node.clone(),
            mode: mode(&snapshot.mode).to_string(),
            priority: snapshot.priority,
            next_time: snapshot.next_time.to_string(),
            version: snapshot.version.to_string(),
            requeue_count: snapshot.requeue_count,
            requeue_limit: snapshot.requeue_limit,
            snapshot: serde_json::to_string(&snapshot).map_err(message)?,
            snapshot_hash: validate::hex(&snapshot_hash),
        })
    }

    pub(super) async fn enqueue(&self, payload: payload::Payload) -> Result<(), scheduler::Error> {
        payload.validate_push().map_err(scheduler::Error::Message)?;
        let requests = payload
            .requests
            .into_iter()
            .map(Self::stored)
            .collect::<Result<Vec<_>, _>>()?;
        let encoded = Self::encode(&requests)?;
        let mut connection = self.connection().await?;
        let result: String = self
            .scripts
            .push
            .prepare_invoke()
            .key(self.keys.meta())
            .key(self.keys.traces())
            .key(self.keys.trace_tasks())
            .arg(self.keys.prefix())
            .arg(encoded)
            .invoke_async(&mut connection)
            .await
            .map_err(redis_error)?;
        Self::result(result, "")
    }

    pub(super) async fn claim(
        &self,
        limit: usize,
        worker_id: &str,
        modes: &[net::Mode],
    ) -> Result<Vec<net::Request>, scheduler::Error> {
        validate::worker(worker_id, modes)?;
        let claim_started = tokio::time::Instant::now();
        let restore_deadline = handoff_deadline(claim_started, self.lease)?;
        let modes = modes.iter().map(mode).collect::<Vec<_>>();
        let modes = Self::encode(&modes)?;
        let mut connection = self.connection().await?;
        // This cursor bounds excluded-Request scans without writing Worker-local state to Redis.
        // A Redis Scheduler lifecycle is bound to one Worker, so it needs only one cursor.
        let token = self.worker.token()?;
        let mut cursor = self.claim_cursor.lock().await;
        let mut position = cursor.clone();
        let (encoded, encoded_traces) = loop {
            let (
                http_revision,
                http_member,
                browser_revision,
                browser_member,
                scan_complete,
                encoded,
                traces,
            ): ClaimReply = self
                .scripts
                .claim
                .prepare_invoke()
                .key(self.keys.meta())
                .key(self.keys.traces())
                .key(self.keys.worker(worker_id))
                .arg(self.keys.prefix())
                .arg(limit)
                .arg(worker_id)
                .arg(&modes)
                .arg(&position.http.revision)
                .arg(&position.http.member)
                .arg(&position.browser.revision)
                .arg(&position.browser.member)
                .arg(&token)
                .invoke_async(&mut connection)
                .await
                .map_err(redis_error)?;
            let next = Cursor {
                http: Position {
                    revision: http_revision,
                    member: http_member,
                },
                browser: Position {
                    revision: browser_revision,
                    member: browser_member,
                },
            };
            if scan_complete != 0 || !encoded.is_empty() {
                position = next;
                break (encoded, traces);
            }
            if next == position {
                return Err(scheduler::Error::Message(
                    "Redis ready-event cursor did not advance".to_string(),
                ));
            }
            position = next;
        };
        *cursor = if position.has_member() {
            position
        } else {
            Cursor::default()
        };
        drop(cursor);
        drop(connection);

        // Cache errors as well: a broken trace must not invalidate unrelated claims.
        let traces = encoded_traces
            .into_iter()
            .map(|(id, bytes)| {
                let decoded = serde_json::from_slice::<trace::Snapshot>(&bytes)
                    .map_err(|error| error.to_string())
                    .and_then(|snapshot| {
                        snapshot.validate()?;
                        Ok(Arc::new(snapshot))
                    });
                (id, decoded)
            })
            .collect();
        let mut requests = Vec::with_capacity(encoded.len());
        let mut restore_failures = Vec::new();
        let mut restore_error = None;
        for encoded in encoded {
            let value = match serde_json::from_str::<Value>(&encoded) {
                Ok(value) => value,
                Err(error) => {
                    let error = scheduler::Error::InvalidRequest {
                        id: "unknown".to_string(),
                        message: format!("claimed Redis Request cannot be decoded: {error}"),
                    };
                    warn_restore(worker_id, "unknown", "unknown", "unknown", &error);
                    restore_error.get_or_insert(error);
                    continue;
                }
            };
            let id = value
                .get("id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .unwrap_or("unknown")
                .to_string();
            let segment = match claim_field(&value, "segment") {
                Ok(segment) => segment,
                Err(error) => {
                    let version = value
                        .get("version")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    warn_restore(worker_id, &id, "unknown", version, &error);
                    restore_error.get_or_insert(error);
                    continue;
                }
            };
            let version = match claim_field(&value, "version") {
                Ok(version) => version,
                Err(error) => {
                    warn_restore(worker_id, &id, &segment, "unknown", &error);
                    restore_error.get_or_insert(error);
                    continue;
                }
            };
            match serde_json::from_value::<Claimed>(value) {
                Ok(claimed) if key::segment(&claimed.id) == segment => {
                    match Self::restore(&claimed, &traces) {
                        Ok(request) => requests.push(request),
                        Err(error) => restore_failures.push(RestoreFailure::Request {
                            segment,
                            version,
                            id,
                            message: error.to_string(),
                            requeue_limit: snapshot_requeue_limit(&claimed),
                        }),
                    }
                }
                Ok(_) => restore_failures.push(RestoreFailure::Request {
                    segment,
                    version,
                    id: id.clone(),
                    message: scheduler::Error::InvalidRequest {
                        id,
                        message: "claimed Redis Request id does not match its queue segment"
                            .to_string(),
                    }
                    .to_string(),
                    requeue_limit: None,
                }),
                Err(error) => restore_failures.push(RestoreFailure::Request {
                    segment,
                    version,
                    id: id.clone(),
                    message: scheduler::Error::InvalidRequest {
                        id,
                        message: format!("claimed Redis Request cannot be decoded: {error}"),
                    }
                    .to_string(),
                    requeue_limit: None,
                }),
            }
        }

        // Damaged-Request settlement and valid-Request lease handoff are
        // independent. Run both groups against the same deadline so a slow
        // recovery cannot consume a valid peer's handoff budget.
        let settlements = futures_util::future::join_all(restore_failures.into_iter().map(
            |failure| async move {
                let (id, segment, version) = failure.details();
                let settled = tokio::time::timeout_at(
                    restore_deadline,
                    self.settle_restore_failure(failure, worker_id),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(scheduler::Error::Unavailable(format!(
                        "Redis Request restoration settlement exceeded its lease handoff deadline: {id}"
                    )))
                });
                if let Err(error) = &settled {
                    warn_restore(worker_id, &id, &segment, &version, error);
                }
                settled
            },
        ));
        let refreshed =
            futures_util::future::join_all(requests.into_iter().map(|mut request| async move {
                let result = tokio::time::timeout_at(
                    restore_deadline,
                    self.refresh_claimed_lease(&request, worker_id),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(scheduler::Error::Unavailable(format!(
                        "Redis Request lease refresh exceeded its Engine handoff deadline: {}",
                        request.id
                    )))
                });
                match result {
                    Ok(lease_time) => {
                        request.lease_time = lease_time;
                        Ok(request)
                    }
                    Err(error) => Err((request, error)),
                }
            }));
        let (settlements, refreshed) = tokio::join!(settlements, refreshed);
        for error in settlements.into_iter().filter_map(Result::err) {
            restore_error.get_or_insert(error);
        }

        let mut requests = Vec::with_capacity(refreshed.len());
        for result in refreshed {
            match result {
                Ok(request) => requests.push(request),
                Err((request, error)) => {
                    tracing::warn!(
                        request_id = %request.id,
                        version = request.version,
                        worker_id = %worker_id,
                        error = %error,
                        "Redis claimed Request lease could not be refreshed before Engine handoff"
                    );
                    restore_error.get_or_insert(error);
                }
            }
        }

        if requests.is_empty()
            && let Some(error) = restore_error
        {
            return Err(error);
        }
        Ok(requests)
    }

    pub(super) async fn recover_offline_worker(
        &self,
        worker_id: &str,
    ) -> Result<usize, scheduler::Error> {
        if worker_id.trim().is_empty() {
            return Err(scheduler::Error::Message(
                "worker_id must not be empty".to_string(),
            ));
        }
        let mut connection = self.connection().await?;
        let worker_key = self.keys.worker(worker_id);
        let offline_time: Option<String> = redis::cmd("HGET")
            .arg(&worker_key)
            .arg("offline_time")
            .query_async(&mut connection)
            .await
            .map_err(redis_error)?;
        match offline_time {
            None => {
                return Err(scheduler::Error::Message(format!(
                    "Redis Worker is not registered: {worker_id}"
                )));
            }
            Some(value) if value.is_empty() => {
                return Err(scheduler::Error::Message(format!(
                    "Redis Worker must be offline before recovery: {worker_id}"
                )));
            }
            Some(value) if value.parse::<i64>().ok().is_none_or(|value| value <= 0) => {
                return Err(scheduler::Error::Message(format!(
                    "Redis Worker offline time is invalid: {worker_id}"
                )));
            }
            Some(_) => {}
        }

        let mut recovered = 0;
        for mode in [HTTP, BROWSER] {
            let mut cursor = 0;
            loop {
                let (next, segments) =
                    processing(&mut connection, &self.keys, worker_id, mode, cursor).await?;
                for segment in segments {
                    if self
                        .recover_segment(&mut connection, &segment, worker_id)
                        .await?
                    {
                        recovered += 1;
                    }
                }
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
        }
        Ok(recovered)
    }

    async fn recover_segment(
        &self,
        connection: &mut redis::aio::ConnectionManager,
        segment: &str,
        worker_id: &str,
    ) -> Result<bool, scheduler::Error> {
        let key = self.keys.request_segment(segment);
        let values: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(&key)
            .arg(&[
                "state",
                "leased_by",
                "version",
                "id",
                "task_id",
                "trace_id",
                "node",
                "mode",
                "priority",
                "snapshot",
                "snapshot_hash",
            ])
            .query_async(connection)
            .await
            .map_err(redis_error)?;
        let fields: [Option<String>; 11] = values.try_into().map_err(|_| {
            scheduler::Error::Message(
                "Redis offline Worker recovery returned an invalid Request field count".to_string(),
            )
        })?;
        let [
            state,
            leased_by,
            version,
            id,
            task_id,
            trace_id,
            node,
            stored_mode,
            priority,
            snapshot,
            snapshot_hash,
        ] = fields;
        if state.as_deref() != Some("1") || leased_by.as_deref() != Some(worker_id) {
            return Ok(false);
        }
        let id = id.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: segment.to_owned(),
            message: "offline Worker recovery found a Request without id".to_string(),
        })?;
        let version = version.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without version".to_string(),
        })?;
        let task_id = task_id.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without task_id".to_string(),
        })?;
        let trace_id = trace_id.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without trace_id".to_string(),
        })?;
        let node = node.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without node".to_string(),
        })?;
        let stored_mode = stored_mode.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without mode".to_string(),
        })?;
        let priority = priority
            .and_then(|value| value.parse::<i32>().ok())
            .ok_or_else(|| scheduler::Error::InvalidRequest {
                id: id.clone(),
                message: "offline Worker recovery found an invalid Request priority".to_string(),
            })?;
        let snapshot = snapshot.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without Snapshot".to_string(),
        })?;
        let snapshot_hash = snapshot_hash.ok_or_else(|| scheduler::Error::InvalidRequest {
            id: id.clone(),
            message: "offline Worker recovery found a Request without Snapshot hash".to_string(),
        })?;
        let claimed = Claimed {
            id: id.clone(),
            task_id,
            trace_id,
            node,
            mode: stored_mode,
            priority,
            next_time: "0".to_string(),
            version: version.clone(),
            requeue_count: 0,
            requeue_limit: 0,
            leased_by: worker_id.to_string(),
            lease_time: "0".to_string(),
            snapshot,
            snapshot_hash,
            failed_workers: Vec::new(),
        };
        self.recover(
            segment,
            worker_id,
            &version,
            &id,
            "offline Worker recovery",
            RecoverOptions {
                requeue_limit: snapshot_requeue_limit(&claimed),
                require_offline: true,
            },
        )
        .await?;
        Ok(true)
    }

    pub(super) async fn pending(
        &self,
        worker_id: &str,
        modes: &[net::Mode],
    ) -> Result<bool, scheduler::Error> {
        validate::worker(worker_id, modes)?;
        let modes = modes.iter().map(mode).collect::<Vec<_>>();
        let modes = Self::encode(&modes)?;
        let mut connection = self.connection().await?;
        let pending: i64 = self
            .scripts
            .pending
            .prepare_invoke()
            .arg(self.keys.prefix())
            .arg(worker_id)
            .arg(modes)
            .invoke_async(&mut connection)
            .await
            .map_err(redis_error)?;
        Ok(pending != 0)
    }

    pub(super) async fn initialize(
        &self,
        trace_id: String,
        snapshot: trace::Snapshot,
        requests: Vec<net::Request>,
    ) -> Result<(), scheduler::Error> {
        if trace_id.is_empty() {
            return Err(scheduler::Error::Message(
                "trace_id must not be empty".to_string(),
            ));
        }
        let initial_stats = snapshot
            .validate()
            .and_then(|()| snapshot.initial_stats())
            .map_err(|message| scheduler::Error::InvalidTrace {
                id: trace_id.clone(),
                message,
            })?;
        if requests.iter().any(|request| request.trace_id != trace_id) {
            return Err(scheduler::Error::Message(
                "all initial requests must reference the initialized trace_id".to_string(),
            ));
        }
        if requests
            .iter()
            .any(|request| request.task_id != snapshot.task_id)
        {
            return Err(scheduler::Error::Message(
                "all initial requests must reference the Trace Snapshot task_id".to_string(),
            ));
        }
        let payload = payload::Payload::new().requests(requests);
        payload.validate_push().map_err(scheduler::Error::Message)?;
        let requests = payload.requests;

        let requests = requests
            .into_iter()
            .map(Self::stored)
            .collect::<Result<Vec<_>, _>>()?;
        let encoded_trace = Self::encode(&snapshot)?;
        let encoded_requests = Self::encode(&requests)?;
        let encoded_stats = Self::encode(&initial_stats)?;
        let mut connection = self.connection().await?;
        let result: String = self
            .scripts
            .init
            .prepare_invoke()
            .key(self.keys.meta())
            .key(self.keys.traces())
            .key(self.keys.trace_tasks())
            .key(self.keys.stats(&trace_id))
            .arg(self.keys.prefix())
            .arg(&trace_id)
            .arg(&snapshot.task_id)
            .arg(encoded_trace)
            .arg(encoded_requests)
            .arg(encoded_stats)
            .invoke_async(&mut connection)
            .await
            .map_err(redis_error)?;
        Self::result(result, &trace_id)
    }

    fn restore(
        claimed: &Claimed,
        traces: &HashMap<String, Result<Arc<trace::Snapshot>, String>>,
    ) -> Result<net::Request, scheduler::Error> {
        let version = validate::integer(&claimed.version, &claimed.id, "version")?;
        let next_time = validate::integer(&claimed.next_time, &claimed.id, "next_time")?;
        let lease_time = validate::integer(&claimed.lease_time, &claimed.id, "lease_time")?;
        let mut snapshot = serde_json::from_str::<net::request::Snapshot>(&claimed.snapshot)
            .map_err(|error| scheduler::Error::InvalidRequest {
                id: claimed.id.clone(),
                message: error.to_string(),
            })?;
        validate::snapshot_hash(&snapshot, &claimed.snapshot_hash, &claimed.id)?;
        let mode = parse_mode(&claimed.mode)?;
        for (field, matches) in [
            ("id", snapshot.id == claimed.id),
            ("task_id", snapshot.task_id == claimed.task_id),
            ("trace_id", snapshot.trace_id == claimed.trace_id),
            ("node", snapshot.node == claimed.node),
            ("mode", snapshot.mode == mode),
            ("priority", snapshot.priority == claimed.priority),
            (
                "requeue_limit",
                snapshot.requeue_limit == claimed.requeue_limit,
            ),
        ] {
            if !matches {
                return Err(scheduler::Error::InvalidRequest {
                    id: claimed.id.clone(),
                    message: format!("claimed Redis Request {field} does not match its Snapshot"),
                });
            }
        }
        snapshot.version = version;
        snapshot.next_time = next_time;
        snapshot.requeue_count = claimed.requeue_count;
        snapshot.requeue_limit = claimed.requeue_limit;
        snapshot.failed_workers = claimed.failed_workers.clone();
        snapshot.state = net::State::Pending;
        snapshot.leased_by.clear();
        snapshot.lease_time = 0;

        let trace = traces
            .get(&claimed.trace_id)
            .ok_or_else(|| scheduler::Error::TraceNotFound(claimed.trace_id.clone()))?
            .as_ref()
            .map_err(|message| scheduler::Error::InvalidTrace {
                id: claimed.trace_id.clone(),
                message: message.clone(),
            })?;
        validate_trace_binding(&snapshot, trace.as_ref(), &claimed.trace_id)?;
        let mut request = snapshot
            .restore(Some(Arc::clone(trace)))
            .map_err(|message| scheduler::Error::InvalidRequest {
                id: claimed.id.clone(),
                message,
            })?;
        request.state = net::State::Processing;
        request.leased_by = claimed.leased_by.clone();
        request.lease_time = lease_time;
        request.version = version;
        request.mode = mode;
        request.requeue_count = claimed.requeue_count;
        request.requeue_limit = claimed.requeue_limit;
        request.failed_workers = claimed.failed_workers.clone();
        Ok(request)
    }

    async fn recover(
        &self,
        segment: &str,
        worker_id: &str,
        version: &str,
        id: &str,
        reason: &str,
        options: RecoverOptions,
    ) -> Result<(), scheduler::Error> {
        let mut connection = self.connection().await?;
        let result: String = self
            .scripts
            .recover
            .prepare_invoke()
            .key(self.keys.request_segment(segment))
            .key(self.keys.meta())
            .key(self.keys.worker(worker_id))
            .arg(self.keys.prefix())
            .arg(segment)
            .arg(worker_id)
            .arg(version)
            .arg(reason)
            .arg(
                options
                    .requeue_limit
                    .map(|value| value.to_string())
                    .unwrap_or_default(),
            )
            .arg(if options.require_offline { "1" } else { "0" })
            .invoke_async(&mut connection)
            .await
            .map_err(redis_error)?;
        Self::result(result, id)
    }

    async fn settle_restore_failure(
        &self,
        failure: RestoreFailure,
        worker_id: &str,
    ) -> Result<(), scheduler::Error> {
        match failure {
            RestoreFailure::Request {
                segment,
                version,
                id,
                message,
                requeue_limit,
            } => {
                self.recover(
                    &segment,
                    worker_id,
                    &version,
                    &id,
                    &message,
                    RecoverOptions {
                        requeue_limit,
                        require_offline: false,
                    },
                )
                .await
            }
        }
    }
}

impl RestoreFailure {
    fn details(&self) -> (String, String, String) {
        match self {
            Self::Request {
                id,
                segment,
                version,
                ..
            } => (id.clone(), segment.clone(), version.clone()),
        }
    }
}

fn handoff_deadline(
    start: tokio::time::Instant,
    lease: scheduler::Lease,
) -> Result<tokio::time::Instant, scheduler::Error> {
    let budget = lease
        .timeout()
        .checked_sub(lease.interval())
        .expect("Scheduler Lease interval is shorter than its timeout");
    start.checked_add(budget).ok_or_else(|| {
        scheduler::Error::Message("Redis lease handoff deadline exceeds runtime range".to_string())
    })
}

fn validate_trace_binding(
    snapshot: &net::request::Snapshot,
    trace: &trace::Snapshot,
    trace_id: &str,
) -> Result<(), scheduler::Error> {
    if trace.task_id != snapshot.task_id {
        return Err(scheduler::Error::InvalidTrace {
            id: trace_id.to_string(),
            message: "Request Snapshot task_id does not match Trace Snapshot".to_string(),
        });
    }
    if let Some(config) = trace.dsl.as_ref()
        && !config.graph.nodes.contains_key(&snapshot.node)
    {
        return Err(scheduler::Error::InvalidTrace {
            id: trace_id.to_string(),
            message: format!(
                "Request Snapshot node does not exist in Trace Snapshot: {}",
                snapshot.node
            ),
        });
    }
    Ok(())
}

fn snapshot_requeue_limit(claimed: &Claimed) -> Option<i32> {
    let snapshot = serde_json::from_str::<net::request::Snapshot>(&claimed.snapshot).ok()?;
    let actual = snapshot.hash().ok()?;
    let matches = validate::hex(&actual) == claimed.snapshot_hash
        && snapshot.id == claimed.id
        && snapshot.task_id == claimed.task_id
        && snapshot.trace_id == claimed.trace_id
        && snapshot.node == claimed.node
        && mode(&snapshot.mode) == claimed.mode
        && snapshot.priority == claimed.priority
        && (0..=net::request::MAX_REQUEUES).contains(&snapshot.requeue_limit);
    matches.then_some(snapshot.requeue_limit)
}

fn claim_field(value: &Value, field: &str) -> Result<String, scheduler::Error> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| scheduler::Error::InvalidRequest {
            id: "unknown".to_string(),
            message: format!("claimed Redis Request has no valid {field}"),
        })
}

fn warn_restore(
    worker_id: &str,
    id: &str,
    segment: &str,
    version: &str,
    error: &dyn std::fmt::Display,
) {
    tracing::warn!(
        request_id = %id,
        segment = %segment,
        version = %version,
        worker_id = %worker_id,
        error = %error,
        "Redis Request restoration settlement failed"
    );
}
