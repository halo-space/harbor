use std::time::Duration;

use harbor::{net, scheduler};
#[cfg(any(feature = "mysql", feature = "postgres"))]
use sha2::{Digest as _, Sha256};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(30);
const CLAIM_LIMIT: usize = 5;

#[derive(Debug)]
pub(super) struct Config {
    pub(super) id: Option<String>,
    pub(super) host: Option<String>,
    pub(super) version: Option<String>,
    pub(super) modes: Vec<net::Mode>,
    pub(super) claim_limit: usize,
    pub(super) heartbeat_interval: Duration,
    pub(super) heartbeat_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            id: None,
            host: None,
            version: None,
            modes: vec![net::Mode::Http],
            claim_limit: CLAIM_LIMIT,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            heartbeat_timeout: HEARTBEAT_TIMEOUT,
        }
    }
}

impl Config {
    pub(super) fn set_modes(
        &mut self,
        modes: impl IntoIterator<Item = net::Mode>,
    ) -> Result<(), scheduler::Error> {
        let mut http = false;
        let mut browser = false;
        for mode in modes {
            match mode {
                net::Mode::Http => http = true,
                net::Mode::Browser => browser = true,
            }
        }
        if !http && !browser {
            return Err(scheduler::Error::Message(
                "worker modes must not be empty".to_string(),
            ));
        }
        self.modes.clear();
        if http {
            self.modes.push(net::Mode::Http);
        }
        if browser {
            self.modes.push(net::Mode::Browser);
        }
        Ok(())
    }

    pub(super) fn set_heartbeat(
        &mut self,
        interval: Duration,
        timeout: Duration,
    ) -> Result<(), scheduler::Error> {
        let interval_ms = milliseconds("heartbeat interval", interval)?;
        let timeout_ms = milliseconds("heartbeat timeout", timeout)?;
        if interval_ms >= timeout_ms {
            return Err(scheduler::Error::Message(
                "heartbeat interval must be shorter than heartbeat timeout".to_string(),
            ));
        }
        self.heartbeat_interval = interval;
        self.heartbeat_timeout = timeout;
        Ok(())
    }

    pub(super) fn set_claim_limit(&mut self, limit: usize) -> Result<(), scheduler::Error> {
        if limit == 0 {
            return Err(scheduler::Error::Message(
                "worker claim limit must be positive".to_string(),
            ));
        }
        self.claim_limit = limit;
        Ok(())
    }
}

pub(super) fn pending_recovery(id: &str) -> scheduler::Error {
    scheduler::Error::Message(format!(
        "Worker {id} still owns processing requests; recover them before registering the same ID"
    ))
}

#[cfg(any(feature = "mysql", feature = "postgres"))]
pub(super) fn registration_token(worker_id: &str, open_key: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(worker_id.as_bytes());
    hash.update(b"\0");
    hash.update(open_key.as_bytes());
    let bytes = hash.finalize();
    let mut value = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        write!(&mut value, "{byte:02x}").expect("writing to String cannot fail");
    }
    value
}

pub(super) fn milliseconds(name: &str, value: Duration) -> Result<i64, scheduler::Error> {
    let value = i64::try_from(value.as_millis()).map_err(|_| {
        scheduler::Error::Message(format!(
            "{name} does not fit a signed 64-bit millisecond value"
        ))
    })?;
    if value <= 0 {
        Err(scheduler::Error::Message(format!(
            "{name} must be positive"
        )))
    } else {
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_settings_leave_the_worker_config_unchanged() {
        let mut config = Config::default();
        assert!(config.set_modes([]).is_err());
        assert!(config.set_claim_limit(0).is_err());
        assert!(
            config
                .set_heartbeat(Duration::from_micros(999), HEARTBEAT_TIMEOUT)
                .is_err()
        );
        assert!(
            config
                .set_heartbeat(HEARTBEAT_TIMEOUT, HEARTBEAT_TIMEOUT)
                .is_err()
        );
        assert_eq!(config.modes, [net::Mode::Http]);
        assert_eq!(config.claim_limit, CLAIM_LIMIT);
        assert_eq!(config.heartbeat_interval, HEARTBEAT_INTERVAL);
        assert_eq!(config.heartbeat_timeout, HEARTBEAT_TIMEOUT);
    }
}
