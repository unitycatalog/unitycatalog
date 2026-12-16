create table uc_snippet_asset_links (
    id binary(16) not null primary key,
    snippet_id binary(16) not null,
    position integer not null,
    category varchar(16) not null,
    asset_type varchar(32) not null,
    asset_scope_id varchar(64),
    asset_uuid binary(16),
    asset_url varchar(2048)
) engine=InnoDB;
