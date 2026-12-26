#[path = "support/scheduler/conformance.rs"]
mod conformance;

use harbor::Memory;
use harbor::scheduler::Lease;

fn new() -> Memory {
    Memory::new()
        .with_modes([harbor::net::Mode::Http, harbor::net::Mode::Browser])
        .unwrap()
}

fn short_lease() -> Memory {
    let (timeout, refresh) = conformance::Timing::memory().lease();
    let lease = Lease::new(timeout, refresh).unwrap();
    new().with_lease(lease)
}

#[tokio::test]
async fn counts_filtered_starts() {
    let scheduler = new();
    conformance::filtered_starts(&scheduler).await;
    for (id, expected) in [("blocked", (2, 0, 2)), ("mixed", (2, 1, 1))] {
        let stats = &scheduler.trace_stats(id)["index"];
        assert_eq!((stats.total, stats.done, stats.filter), expected);
    }
}

#[tokio::test]
async fn conforms_to_the_contract() {
    conformance::run(new, true, conformance::Timing::memory()).await;
    conformance::lease(short_lease(), conformance::Timing::memory()).await;
}
