create table uc_knowledge_terms (
    id uuid not null primary key,
    record_type varchar(8) not null,
    record_id uuid not null,
    field varchar(16) not null,
    term varchar(128) not null,
    tf integer not null,
    field_length integer not null,
    constraint uq_knowledge_terms_record_field_term unique (record_id, field, term)
);
