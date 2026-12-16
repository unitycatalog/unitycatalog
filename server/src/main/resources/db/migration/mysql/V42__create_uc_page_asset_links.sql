create table uc_page_asset_links (
    id binary(16) not null primary key,
    page_id binary(16) not null,
    category varchar(32) not null,
    asset_type varchar(32) not null,
    asset_scope_id varchar(64),
    asset_uuid binary(16),
    asset_url varchar(2048),
    create_time datetime(6) not null
) engine=InnoDB;
