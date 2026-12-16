create table uc_snippets (
    id binary(16) not null primary key,
    source_id binary(16) not null,
    external_id varchar(512) not null,
    body mediumtext,
    synonyms_json mediumtext,
    content_hash varchar(64) not null,
    source_update_time datetime(6),
    create_time datetime(6) not null,
    display_name varchar(200)
) engine=InnoDB;
