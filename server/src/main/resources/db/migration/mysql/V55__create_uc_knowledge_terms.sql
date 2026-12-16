create table uc_knowledge_terms (
    id binary(16) not null primary key,
    record_type varchar(8) not null,
    record_id binary(16) not null,
    field varchar(16) not null,
    term varchar(128) not null,
    tf integer not null,
    field_length integer not null,
    constraint uq_knowledge_terms_record_field_term unique (record_id, field, term)
) engine=InnoDB;
