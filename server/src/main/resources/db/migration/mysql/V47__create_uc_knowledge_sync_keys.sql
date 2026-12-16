create table uc_knowledge_sync_keys (
    id binary(16) not null primary key,
    source_id binary(16) not null,
    external_id varchar(512) not null,
    record_type varchar(8),
    record_id binary(16),
    content_hash varchar(64),
    source_update_time datetime(6),
    last_seen_run_id bigint not null,
    last_outcome varchar(16) not null,
    constraint uq_sync_keys_source_external unique (source_id, external_id)
) engine=InnoDB;
