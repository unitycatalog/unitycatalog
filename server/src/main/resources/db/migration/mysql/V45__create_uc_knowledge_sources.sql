create table uc_knowledge_sources (
    id binary(16) not null primary key,
    display_name varchar(200) not null,
    description varchar(4096),
    create_request_id binary(16),
    create_requester varchar(255),
    create_time datetime(6) not null,
    update_time datetime(6) not null,
    constraint uq_knowledge_sources_request unique (create_request_id)
) engine=InnoDB;
