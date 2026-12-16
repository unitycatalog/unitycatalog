create table uc_domains (
    id binary(16) not null,
    domain_id varchar(63) not null,
    tag_key varchar(256) not null,
    draft bit not null,
    icon_name varchar(64),
    icon_color varchar(7),
    subtitle varchar(280),
    description varchar(4096),
    create_time datetime(6) not null,
    update_time datetime(6) not null,
    constraint pk_domains primary key (id),
    constraint uq_domains_domain_id unique (domain_id),
    constraint uq_domains_tag_key unique (tag_key)
) engine=InnoDB;
