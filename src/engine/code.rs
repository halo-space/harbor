use std::sync::Arc;

use crate::scheduler;

#[doc(hidden)]
pub struct Init {
    trace: Option<(String, String)>,
    attachment: Option<crate::item::attachment::Config>,
}

impl Init {
    pub(crate) fn new(
        trace: Option<(String, String)>,
        attachment: Option<crate::item::attachment::Config>,
    ) -> Self {
        Self { trace, attachment }
    }
}

impl<S> super::init::Init<S> for Init
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
{
    #[cfg(feature = "runtime-tracing")]
    fn identity(&self) -> Option<(&str, &str)> {
        self.trace
            .as_ref()
            .map(|(task, trace)| (task.as_str(), trace.as_str()))
    }

    fn validate(&self) -> Result<(), crate::Error> {
        if let Some(config) = &self.attachment {
            if self.trace.is_none() {
                return Err(crate::Error::message(
                    "with_attachment_config requires a new Code trace; with_load uses spider.attachment",
                ));
            }
            config.validate().map_err(crate::Error::message)?;
        }
        Ok(())
    }

    async fn init(&self, scheduler: Arc<S>) -> Result<super::init::Output, crate::Error> {
        let Some((task_id, trace_id)) = &self.trace else {
            return Ok(super::init::Output::Consume);
        };
        let mut snapshot = crate::trace::Snapshot::code(task_id.clone());
        snapshot.attachment = self
            .attachment
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| crate::Error::message(error.to_string()))?;
        scheduler
            .init(trace_id.clone(), snapshot, Vec::new())
            .await
            .map_err(crate::Error::Scheduler)?;
        Ok(super::init::Output::Start)
    }
}
