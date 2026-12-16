create table uc_snippets (
    id uuid not null primary key,
    source_id uuid not null,
    external_id varchar(512) not null,
    body clob,
    synonyms_json clob,
    content_hash varchar(64) not null,
    source_update_time timestamp(6),
    create_time timestamp(6) not null,
    display_name varchar(200)
);
