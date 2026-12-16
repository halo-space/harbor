mod mysql {
    #[path = "../support/scheduler/conformance.rs"]
    mod conformance;
    mod contract;
    mod coordination;
    mod fixture;
    mod integrity;
    #[path = "../support/scheduler/restart.rs"]
    mod restart;
    mod server;
    mod settlement;
    #[path = "../support/scheduler/sql_namespace.rs"]
    mod sql_namespace;
    #[path = "../support/scheduler/sql_restart.rs"]
    mod sql_restart;
    mod worker;
}
