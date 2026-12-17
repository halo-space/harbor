use std::cell::RefCell;

use crate::{Error, harbor, item::Item, net};

tokio::task_local! {
    static ROWS: RefCell<Vec<Box<dyn Item>>>;
}

// Only the built-in Spider::item participates. Explicit Tx::item calls from a
// user handler must still await their own Store result.
pub(crate) async fn submit(tx: &harbor::Tx, value: impl Item) -> Result<(), Error> {
    let mut pending = Some(value);
    let _ = ROWS.try_with(|rows| {
        if let Some(value) = pending.take() {
            rows.borrow_mut().push(Box::new(value));
        }
    });
    if let Some(value) = pending {
        tx.item(vec![value]).await?;
    }
    Ok(())
}

pub type Call<S> = for<'a> fn(&'a S, <S as harbor::Spider>::Item) -> net::BoxFuture<'a>;

pub struct Function<S>
where
    S: harbor::Spider,
{
    name: &'static str,
    call: Call<S>,
}

impl<S> Function<S>
where
    S: harbor::Spider,
{
    pub fn new(name: &'static str, call: Call<S>) -> Self {
        Self { name, call }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn call<'a>(&self, spider: &'a S, item: S::Item) -> net::BoxFuture<'a> {
        (self.call)(spider, item)
    }

    pub(crate) async fn call_many(&self, spider: &S, items: Vec<S::Item>) -> Result<(), Error> {
        let count = items.len();
        let run = async {
            for item in items {
                self.call(spider, item).await?;
            }
            Ok(())
        };
        if self.name != "item" || count < 2 {
            return run.await;
        }
        let rows = ROWS
            .scope(RefCell::new(Vec::with_capacity(count)), async {
                run.await?;
                Ok::<_, Error>(ROWS.with(RefCell::take))
            })
            .await?;
        if !rows.is_empty() {
            spider.tx().submit(rows).await?;
        }
        Ok(())
    }
}
