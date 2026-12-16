mod postgres {
    #[path = "../support/scheduler/conformance.rs"]
    mod conformance;
    mod contract;
    mod fixture;
    #[path = "../support/scheduler/restart.rs"]
    mod restart;
    mod server;
    #[path = "../support/scheduler/sql_namespace.rs"]
    mod sql_namespace;
    #[path = "../support/scheduler/sql_restart.rs"]
    mod sql_restart;
}
