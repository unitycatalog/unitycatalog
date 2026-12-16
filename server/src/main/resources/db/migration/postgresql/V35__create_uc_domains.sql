create table uc_domains (
    id uuid not null,
    domain_id varchar(63) not null,
    tag_key varchar(256) not null,
    draft boolean not null,
    icon_name varchar(64),
    icon_color varchar(7),
    subtitle varchar(280),
    description varchar(4096),
    create_time timestamp(6) not null,
    update_time timestamp(6) not null,
    constraint uc_domains_pkey primary key (id),
    constraint uq_domains_domain_id unique (domain_id),
    constraint uq_domains_tag_key unique (tag_key)
);
