use std::any::Any;
use std::future::Future;
use std::sync::Arc;

use crate::engine::contract::Execute;
use crate::{harbor, net};

/// The single runtime executor for both code and Rules Traces.
pub struct Executor<P> {
    spider: Arc<P>,
    schemas: Arc<crate::item::schema::Store>,
    #[cfg(feature = "ai")]
    ai: Option<Arc<crate::ai::OpenAI>>,
}

impl<P> Executor<P> {
    pub(crate) fn new(
        spider: Arc<P>,
        schemas: Arc<crate::item::schema::Store>,
        #[cfg(feature = "ai")] ai: Option<Arc<crate::ai::OpenAI>>,
    ) -> Self {
        Self {
            spider,
            schemas,
            #[cfg(feature = "ai")]
            ai,
        }
    }
}

impl<P> Execute for Executor<P>
where
    P: Any + harbor::Spider + Send + Sync + 'static,
{
    #[allow(clippy::manual_async_fn)]
    fn start(&self) -> impl Future<Output = Result<(), crate::Error>> + Send {
        async move { self.spider.start().await }
    }

    async fn allowed_domains(&self, request: &net::Request) -> Result<Vec<String>, crate::Error> {
        let snapshot = trace(request)?;
        let Some(config) = snapshot.dsl.as_ref() else {
            return Ok(self.spider.allowed_domains().await);
        };
        let Some(node) = config.graph.nodes.get(request.node_key()) else {
            return Ok(config.spider.allowed_domains.clone());
        };
        Ok(node
            .allowed_domains
            .clone()
            .unwrap_or_else(|| config.spider.allowed_domains.clone()))
    }

    fn validate(&self, request: &net::Request) -> Result<(), crate::Error> {
        let snapshot = trace(request)?;
        if let Some(config) = snapshot.dsl.as_ref() {
            let Some(node) = config.graph.nodes.get(request.node_key()) else {
                return Err(crate::Error::message(format!(
                    "rules node does not exist: {}",
                    request.node_key()
                )));
            };
            if let Some(scroll) = &request.scroll {
                scroll.check_node(node).map_err(crate::Error::message)?;
            }
            Ok(())
        } else {
            if request.scroll.as_ref().is_some_and(|s| s.key.is_some()) {
                return Err(crate::Error::message("scroll.key requires a Rules node"));
            }
            self.validate_code(request)
        }
    }

    fn parse(
        &self,
        request: net::Request,
        response: net::Response,
    ) -> impl Future<Output = Result<Vec<serde_json::Value>, crate::Error>> + Send {
        #[cfg(feature = "ai")]
        let response = {
            let mut response = response;
            response.attach_ai(self.ai.clone());
            response
        };
        let spider = self.spider.clone();
        let schemas = self.schemas.clone();
        async move {
            let snapshot = trace(&request)?.clone();
            let Some(config) = snapshot.dsl.as_ref() else {
                Self::parse_code(spider.as_ref(), &request, response).await?;
                return Ok(Vec::new());
            };

            crate::engine::rules::executor::execute(
                spider.as_ref(),
                schemas,
                config,
                &request,
                &response,
            )
            .await
        }
    }
}

fn trace(request: &net::Request) -> Result<&Arc<crate::trace::Snapshot>, crate::Error> {
    request.snapshot().ok_or_else(|| {
        crate::Error::message(format!("request is missing Trace Snapshot: {}", request.id))
    })
}

impl<P> Executor<P>
where
    P: Any + harbor::Spider + Send + Sync + 'static,
{
    fn validate_code(&self, request: &net::Request) -> Result<(), crate::Error> {
        if request.node_key() != "index" && self.spider.handler(request.node_key()).is_none() {
            return Err(crate::Error::message(format!(
                "code node is not registered by current spider: {}",
                request.node_key()
            )));
        }
        Ok(())
    }

    async fn parse_code(
        spider: &P,
        request: &net::Request,
        response: net::Response,
    ) -> Result<(), crate::Error> {
        if let Some(handler) = spider.handler(request.node_key()) {
            handler.call(spider, response).await
        } else if request.node_key() == "index" {
            spider.index(response).await
        } else {
            Err(crate::Error::message(format!(
                "code node is not registered by current spider: {}",
                request.node_key()
            )))
        }
    }
}
