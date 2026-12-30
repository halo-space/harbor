use async_trait::async_trait;

use crate::middleware::{Error, Spec};
use crate::{item, net};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Next<T> {
    Continue(T),
    Skip,
}

/// Override the hooks you need with `#[async_trait]` on the impl.
#[async_trait]
pub trait Middleware: Send + Sync {
    /// Opt this instance into a single-node Rules preview. The default never runs user code.
    fn preview(&self, _hook: &str, _spec: &Spec) -> bool {
        false
    }

    fn order(&self, _hook: &str) -> i32 {
        0
    }

    async fn before_spider(&self, _spec: &Spec) -> Result<(), Error> {
        Ok(())
    }

    async fn after_spider(&self, _spec: &Spec) -> Result<(), Error> {
        Ok(())
    }

    async fn before_scheduler(
        &self,
        request: net::Request,
        _spec: &Spec,
    ) -> Result<Next<net::Request>, Error> {
        Ok(Next::Continue(request))
    }

    async fn before_download(
        &self,
        request: net::Request,
        _spec: &Spec,
    ) -> Result<Next<net::Request>, Error> {
        Ok(Next::Continue(request))
    }

    async fn after_download(
        &self,
        response: net::Response,
        _spec: &Spec,
    ) -> Result<Next<net::Response>, Error> {
        Ok(Next::Continue(response))
    }

    async fn before_parse(
        &self,
        response: net::Response,
        _spec: &Spec,
    ) -> Result<Next<net::Response>, Error> {
        Ok(Next::Continue(response))
    }

    async fn before_item(
        &self,
        item: Box<dyn item::Item>,
        _spec: &Spec,
    ) -> Result<Next<Box<dyn item::Item>>, Error> {
        Ok(Next::Continue(item))
    }

    async fn error_download(
        &self,
        _request: &net::Request,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Called once when a Rules field selector exhausts its own retries.
    async fn error_selector(
        &self,
        _response: &net::Response,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn error_parse(
        &self,
        _response: &net::Response,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn error_item(
        &self,
        _item: &dyn item::Item,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), Error> {
        Ok(())
    }
}
