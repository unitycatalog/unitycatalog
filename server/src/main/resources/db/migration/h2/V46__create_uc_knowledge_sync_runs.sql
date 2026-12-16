create table uc_knowledge_sync_runs (
    id uuid not null primary key,
    source_id uuid not null,
    run_id bigint not null,
    state varchar(16) not null,
    created_count bigint not null,
    replaced_count bigint not null,
    unchanged_count bigint not null,
    failed_count bigint not null,
    dropped_count bigint not null,
    create_time timestamp(6) not null,
    last_merge_time timestamp(6),
    finish_time timestamp(6),
    constraint uq_sync_runs_source_run unique (source_id, run_id)
);
