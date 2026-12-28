use std::future::Future;

use crate::net;

pub trait Download: Send + Sync {
    fn open(&self) -> impl Future<Output = Result<(), crate::downloader::Error>> + Send;

    fn close(&self) -> impl Future<Output = Result<(), crate::downloader::Error>> + Send;

    /// Poll for the initial response, then for each subsequent render.
    /// Dropping the stream stops this attempt without requesting another page.
    fn fetch(
        &self,
        request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, crate::downloader::Error>> + Send;
}
