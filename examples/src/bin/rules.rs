use std::path::PathBuf;

use halo::harbor::item::State;
use halo::harbor::{config, engine};

#[derive(serde::Deserialize, serde::Serialize, macros::Item)]
#[serde(deny_unknown_fields)]
struct Article {
    title: String,
    content: String,
    url: String,
    page_url: String,
    #[serde(skip)]
    state: State,
}

type ArticleItem = Article;

#[macros::harbor]
struct Newspaper;

#[macros::harbor(item = Article)]
impl Newspaper {
    fn name(&self) -> &str {
        "newspaper-worker"
    }

    #[item]
    async fn save(&self, article: ArticleItem) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![article]).await
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rules_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("rules-newspaper.yaml");
    let rules = config::Config::load(rules_path).await?;
    let mut engine = engine::Engine::new()
        .with_rules(rules)
        .with_spider(Newspaper::new())
        .build()
        .with_concurrency(8);

    engine.start().await?;
    println!(
        "completed: {}, failed: {}",
        engine.scheduler().done_len(),
        engine.scheduler().failed_len()
    );
    for error in engine.scheduler().errors() {
        eprintln!("failed request: {error}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn newspaper_rules_are_valid() {
        halo::harbor::config::Config::from_yaml(include_str!("../../rules-newspaper.yaml"))
            .unwrap();
    }

    #[test]
    fn eastmoney_fund_rules_require_browser_details() {
        for rules in [
            include_str!("../../rules-eastmoney-funds-daily.yaml"),
            include_str!("../../rules-eastmoney-funds-history.yaml"),
        ] {
            let config = halo::harbor::config::Config::from_yaml(rules);
            if cfg!(feature = "browser") {
                config.unwrap();
            } else {
                let error = config.unwrap_err().to_string();
                assert!(error.contains("`browser` feature"), "{error}");
            }
        }
    }
}
