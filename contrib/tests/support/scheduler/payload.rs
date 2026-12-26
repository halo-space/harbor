use harbor::{net, payload};

pub(super) const TASK_ID: &str = "conformance-task";
pub(super) const TRACE_ID: &str = "conformance-trace";

pub(crate) fn request(id: &str, url: &str) -> net::Request {
    owned_request(id, url, TASK_ID, TRACE_ID)
}

pub(crate) fn owned_request(id: &str, url: &str, task_id: &str, trace_id: &str) -> net::Request {
    let mut request = net::Request::new(url).unwrap().with_id(id);
    request.task_id = task_id.to_string();
    request.trace_id = trace_id.to_string();
    request
}

pub(crate) fn processing(request: &net::Request) -> payload::Payload {
    payload::Payload::processing(request)
}

pub(crate) fn success(request: &net::Request) -> payload::Payload {
    payload::Payload::done(request, 1, 2)
}

pub(crate) fn failure(request: &net::Request, error: &str) -> payload::Payload {
    payload::Payload::failed(request, 1, 2, error)
}
