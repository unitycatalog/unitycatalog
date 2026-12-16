create table uc_tags (
    id uuid not null,
    securable_type varchar(32) not null,
    securable_id uuid not null,
    tag_key varchar(256) not null,
    tag_value varchar(256),
    source varchar(32) not null,
    create_time timestamp(6) not null,
    primary key (id),
    constraint uq_tags_securable_key unique (securable_id, tag_key)
);
