use halo_harbor_contrib::cron::Crontab;
#[cfg(feature = "redis")]
use halo_harbor_contrib::load::redis::Redis as LoadRedis;
#[cfg(feature = "postgres")]
use halo_harbor_contrib::scheduler::postgres::Postgres;
#[cfg(feature = "redis")]
use halo_harbor_contrib::store::redis::Redis;

#[cfg(all(feature = "redis", feature = "mysql", feature = "postgres"))]
#[test]
fn schedulers_reject_empty_modes_before_open() -> Result<(), harbor::scheduler::Error> {
    use halo_harbor_contrib::scheduler::{mysql::MySql, redis::Redis};
    use harbor::Memory;

    assert!(Memory::new().with_modes([]).is_err());
    assert!(Redis::new("redis://127.0.0.1/")?.with_modes([]).is_err());
    assert!(
        MySql::new("mysql://127.0.0.1/harbor")?
            .with_modes([])
            .is_err()
    );
    assert!(
        Postgres::new("postgres://127.0.0.1/harbor")?
            .with_modes([])
            .is_err()
    );
    Ok(())
}

#[cfg(feature = "redis")]
#[test]
fn redis_item_store_uses_the_public_contrib_path() {
    let store = Redis::new("redis://127.0.0.1/")
        .unwrap()
        .with_namespace("harbor")
        .unwrap();
    assert_eq!(store.topic_key("items"), "harbor:items");
}

#[cfg(feature = "redis")]
#[test]
fn redis_load_uses_the_public_contrib_path() {
    let load = LoadRedis::new("redis://127.0.0.1/", "task-config").unwrap();
    assert_eq!(load.key(), "task-config");
}

#[test]
fn cron_uses_the_public_contrib_path() {
    let cron = Crontab::with_timezone("0 10 * * 1-5", "Asia/Shanghai").unwrap();

    assert_eq!(cron.expression(), "0 10 * * 1-5");
    assert_eq!(cron.timezone().iana_name(), Some("Asia/Shanghai"));
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_scheduler_uses_the_public_contrib_path() {
    assert!(Postgres::new("postgres://postgres:123456@127.0.0.1:5432/postgres").is_ok());
}
