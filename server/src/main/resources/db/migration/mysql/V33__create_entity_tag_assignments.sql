CREATE TABLE uc_entity_tag_assignments (
    updated_at datetime(6),
    entity_id binary(16) not null,
    id binary(16) not null,
    entity_type varchar(32) not null,
    column_name varchar(255) not null,
    tag_key varchar(256) not null,
    tag_value varchar(256) not null,
    updated_by varchar(255),
    primary key (id),
    constraint uc_entity_tag_assignments_key unique (entity_id, entity_type, column_name, tag_key)
) engine=InnoDB;
