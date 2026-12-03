use harbor::item::Map;
use harbor::{Spider, Tx};

#[derive(Clone)]
pub struct RulesSpider {
    tx: Tx,
}

impl Spider for RulesSpider {
    type Item = Map;

    fn name(&self) -> &str {
        "halo-harbor-worker"
    }

    fn tx(&self) -> &Tx {
        &self.tx
    }
}

pub(crate) fn rules(tx: Tx) -> RulesSpider {
    RulesSpider { tx }
}
