use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::Mutex as AsyncMutex;

use crate::middleware::{Error, Middleware, Next, Spec};
use crate::net::Request;

use super::{Config, config::spacing, invalid, on_response};

const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

pub struct Memory {
    state: Mutex<State>,
}

struct State {
    groups: HashMap<String, Arc<Slot>>,
    next_cleanup: Instant,
}

struct Slot {
    max: f64,
    min: Option<f64>,
    turn: AsyncMutex<()>,
    schedule: Mutex<Schedule>,
}

struct Schedule {
    qps: f64,
    next: Instant,
    round: u64,
    // A pause moves the beginning of the recovery window into the future.
    since: Instant,
    successes: u8,
}

impl Slot {
    fn new(config: &Config, now: Instant) -> Self {
        Self {
            max: config.qps(),
            min: config.min_qps(),
            turn: AsyncMutex::new(()),
            schedule: Mutex::new(Schedule {
                qps: config.qps(),
                next: now,
                round: 0,
                since: now,
                successes: 0,
            }),
        }
    }

    fn schedule(&self) -> MutexGuard<'_, Schedule> {
        self.schedule
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn acquire(&self) -> Result<(u64, Instant), Error> {
        // Serialize waiters, but let responses update the schedule while we sleep.
        let _turn = self.turn.lock().await;
        loop {
            let next = {
                let mut state = self.schedule();
                let now = Instant::now();
                if now >= state.next {
                    state.next = now
                        .checked_add(spacing(state.qps)?)
                        .ok_or_else(|| invalid("qps exceeds the runtime clock range"))?;
                    return Ok((state.round, now));
                }
                state.next
            };
            tokio::time::sleep_until(next.into()).await;
        }
    }

    fn report(
        &self,
        round: u64,
        sent: Instant,
        status: u16,
        pause: Option<Duration>,
        now: Instant,
    ) -> Result<(), Error> {
        let Some(min) = self.min else { return Ok(()) };
        let mut state = self.schedule();
        if status == 429 && state.round == round {
            state.qps = (state.qps / 2.0).max(min);
            state.round += 1;
            state.successes = 0;
            state.since = state.since.max(now);
            state.next = state.next.max(
                now.checked_add(spacing(state.qps)?)
                    .ok_or_else(|| invalid("qps exceeds the runtime clock range"))?,
            );
        }
        // Older requests may extend a pause, but cannot decrease the rate again.
        if let Some(delay) = pause {
            let until = now
                .checked_add(delay)
                .ok_or_else(|| invalid("Retry-After exceeds the runtime clock range"))?;
            if until > state.since {
                state.since = until;
                state.next = state.next.max(until);
                state.successes = 0;
            }
        }
        if (200..400).contains(&status)
            && round == state.round
            && sent >= state.since
            && state.qps < self.max
        {
            state.successes = state.successes.saturating_add(1);
            if state.successes >= 3 && now.duration_since(state.since) >= Duration::from_secs(10) {
                state.qps = (state.qps + self.max / 10.0).min(self.max);
                state.since = now;
                state.successes = 0;
            }
        }
        Ok(())
    }
}

impl Default for Memory {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::new(Instant::now())),
        }
    }
}

#[async_trait]
impl Middleware for Memory {
    fn preview(&self, hook: &str, _spec: &Spec) -> bool {
        hook == "before_download"
    }

    fn order(&self, _hook: &str) -> i32 {
        200
    }

    async fn before_download(&self, request: Request, spec: &Spec) -> Result<Next<Request>, Error> {
        let config = Config::from_spec(spec)?;
        let slot = self.group(&config.group(&request)?, &config)?;
        let (round, sent) = slot.acquire().await?;
        if slot.min.is_some() {
            on_response(move |status, pause| async move {
                slot.report(round, sent, status, pause, Instant::now())
            });
        }
        Ok(Next::Continue(request))
    }
}

impl Memory {
    fn group(&self, group: &str, config: &Config) -> Result<Arc<Slot>, Error> {
        let now = Instant::now();
        let mut state = self.state();
        state.cleanup(now);
        if let Some(slot) = state.groups.get(group) {
            if slot.max == config.qps()
                && slot.min == config.min_qps()
                && (slot.min.is_none() || !can_remove(slot, now))
            {
                return Ok(Arc::clone(slot));
            }
            if !can_remove(slot, now) {
                return Err(invalid(
                    "group is already active with a different qps or adaptive policy",
                ));
            }
        }
        let slot = Arc::new(Slot::new(config, now));
        state.groups.insert(group.to_string(), Arc::clone(&slot));
        Ok(slot)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl State {
    fn new(now: Instant) -> Self {
        Self {
            groups: HashMap::new(),
            next_cleanup: cleanup_deadline(now),
        }
    }

    fn cleanup(&mut self, now: Instant) {
        if now < self.next_cleanup {
            return;
        }
        self.groups.retain(|_, slot| !can_remove(slot, now));
        self.next_cleanup = cleanup_deadline(now);
    }
}

fn can_remove(slot: &Arc<Slot>, now: Instant) -> bool {
    if Arc::strong_count(slot) != 1 {
        return false;
    }
    let next = slot.schedule().next;
    next <= now && (slot.min.is_none() || now.duration_since(next) >= CLEANUP_INTERVAL)
}

fn cleanup_deadline(now: Instant) -> Instant {
    now.checked_add(CLEANUP_INTERVAL).unwrap_or(now)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(qps: f64) -> Config {
        Config::from_spec(&Spec::new("rate_limit").args(serde_json::json!({"qps": qps}))).unwrap()
    }

    fn adaptive() -> Config {
        Config::from_spec(&Spec::new("rate_limit").args(serde_json::json!({
            "qps": 10, "adaptive": true, "min_qps": 4
        })))
        .unwrap()
    }

    #[test]
    fn one_decrease_per_round_and_no_early_recovery_at_the_floor() {
        let start = Instant::now();
        let slot = Slot::new(&adaptive(), start);
        let at = |seconds| start + Duration::from_secs(seconds);
        for _ in 0..10 {
            slot.report(0, start, 429, None, at(1)).unwrap();
        }
        assert_eq!(slot.schedule().qps, 5.0);
        slot.report(1, at(2), 429, None, at(2)).unwrap();
        slot.report(2, at(3), 429, None, at(3)).unwrap();
        assert_eq!(slot.schedule().round, 3);
        assert_eq!(slot.schedule().qps, 4.0);
        slot.report(2, at(2), 200, None, at(11)).unwrap();
        assert_eq!(slot.schedule().successes, 0);
        for time in 10..=12 {
            slot.report(3, at(time), 200, None, at(time)).unwrap();
        }
        assert_eq!(slot.schedule().qps, 4.0);
        slot.report(3, at(13), 200, None, at(13)).unwrap();
        assert_eq!(slot.schedule().qps, 5.0);
        // Successful responses sent before the increase do not fill the new window.
        slot.report(3, at(12), 200, None, at(23)).unwrap();
        for time in 23..=24 {
            slot.report(3, at(time), 200, None, at(time)).unwrap();
        }
        assert_eq!(slot.schedule().qps, 5.0);
        for time in 25..=100 {
            slot.report(3, at(time), 200, None, at(time)).unwrap();
        }
        assert_eq!(slot.schedule().qps, 10.0);
    }

    #[test]
    fn old_rounds_extend_but_never_shorten_a_pause() {
        let start = Instant::now();
        let slot = Slot::new(&adaptive(), start);
        let at = |seconds| start + Duration::from_secs(seconds);
        slot.report(0, start, 429, None, at(1)).unwrap();
        slot.report(0, start, 429, Some(Duration::from_secs(30)), at(2))
            .unwrap();
        slot.report(0, start, 503, Some(Duration::from_secs(2)), at(3))
            .unwrap();
        assert_eq!(slot.schedule().round, 1);
        assert_eq!(slot.schedule().next, at(32));
        for time in 32..=34 {
            slot.report(1, at(time), 200, None, at(time)).unwrap();
        }
        assert_eq!(slot.schedule().qps, 5.0);
        slot.report(1, at(42), 200, None, at(42)).unwrap();
        assert_eq!(slot.schedule().qps, 6.0);
    }

    #[tokio::test]
    async fn feedback_is_attempt_local_and_waiters_recheck_a_pause() {
        use crate::middleware::rate_limit::Feedback;
        use crate::net::{Response, StatusCode};
        let limiter = Memory::default();
        let spec = Spec::new("rate_limit").args(serde_json::json!({"adaptive":true, "qps":20}));
        let request = Request::new("https://example.com/").unwrap();
        let acquire = || Feedback::collect(limiter.before_download(request.clone(), &spec));
        let (result, ignored) = acquire().await;
        result.unwrap();
        ignored
            .report(&Ok(Response::new(request.clone(), StatusCode(503), "")))
            .await;
        let (result, pause) = acquire().await;
        result.unwrap();
        let mut response = Response::new(request.clone(), StatusCode(503), "");
        response.headers.try_set("retry-after", "1").unwrap();
        let ((result, _), started) = tokio::join!(biased;
            acquire(),
            async {
                let now = Instant::now();
                pause.report(&Ok(response)).await;
                now
            }
        );
        result.unwrap();
        assert!(started.elapsed() >= Duration::from_secs(1));
        let state = limiter.state();
        let schedule = state.groups["example.com"].schedule();
        assert_eq!(schedule.round, 0);
        assert_eq!(schedule.qps, 20.0);
    }

    #[tokio::test]
    async fn only_adaptive_groups_react_to_explicit_http_errors() {
        use crate::downloader::Error::HttpStatus;
        use crate::middleware::rate_limit::Feedback;
        let limiter = Memory::default();
        let spec = |group, adaptive| {
            Spec::new("rate_limit").args(serde_json::json!({
                "group":group, "qps":100, "adaptive":adaptive,
            }))
        };
        let request = Request::new("https://example.com/").unwrap();
        for (name, enabled, code) in [
            ("fixed", false, 429),
            ("one", true, 429),
            ("other", true, 500),
        ] {
            let (result, feedback) =
                Feedback::collect(limiter.before_download(request.clone(), &spec(name, enabled)))
                    .await;
            result.unwrap();
            feedback
                .report(&Err(HttpStatus {
                    status: code,
                    retry_after: Some(Duration::from_secs(5)),
                }))
                .await;
        }
        assert!(
            limiter
                .before_download(request, &spec("one", false))
                .await
                .is_err()
        );
        let state = limiter.state();
        assert_eq!(state.groups["one"].schedule().qps, 50.0);
        for name in ["fixed", "other"] {
            let schedule = state.groups[name].schedule();
            assert_eq!(schedule.qps, 100.0);
            assert_eq!(schedule.round, 0);
            assert!(schedule.next < Instant::now() + Duration::from_secs(1));
        }
    }

    #[tokio::test]
    async fn limits_concurrent_requests_in_the_same_group() {
        let memory = Memory::default();
        let spec = Spec::new("rate_limit").args(serde_json::json!({
            "group": "api",
            "qps": 100.0
        }));
        let started = Instant::now();
        let (first, second) = tokio::join!(
            memory.before_download(Request::new("https://example.com/1").unwrap(), &spec,),
            memory.before_download(Request::new("https://example.com/2").unwrap(), &spec,)
        );
        first.unwrap();
        second.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(8));
    }

    #[tokio::test]
    async fn rejects_conflicting_qps_without_changing_the_schedule() {
        let memory = Memory::default();
        let first = Spec::new("rate_limit").args(serde_json::json!({"group": "api", "qps": 1.0}));
        memory
            .before_download(Request::new("https://example.com/1").unwrap(), &first)
            .await
            .unwrap();
        let slot = Arc::clone(memory.state().groups.get("api").unwrap());
        let scheduled = slot.schedule().next;
        let second = Spec::new("rate_limit").args(serde_json::json!({"group": "api", "qps": 2.0}));
        assert!(
            memory
                .before_download(Request::new("https://example.com/2").unwrap(), &second)
                .await
                .is_err()
        );
        assert_eq!(slot.schedule().next, scheduled);
    }

    #[test]
    fn replaces_an_inactive_elapsed_group() {
        let memory = Memory::default();
        let now = Instant::now();
        memory
            .state()
            .groups
            .insert("api".to_string(), Arc::new(Slot::new(&config(1.0), now)));
        let current = memory.group("api", &config(2.0)).unwrap();
        assert_eq!(current.max, 2.0);
    }
}
