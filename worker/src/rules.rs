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

    async fn index(&self, _response: harbor::Response) -> Result<(), harbor::Error> {
        Err(harbor::Error::message(
            "Rules Worker cannot parse a code trace; register the code Spider with with_spider",
        ))
    }
}

pub(crate) fn rules(tx: Tx) -> RulesSpider {
    RulesSpider { tx }
}
