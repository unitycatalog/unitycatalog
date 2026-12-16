create table uc_page_asset_links (
    id uuid not null primary key,
    page_id uuid not null,
    category varchar(32) not null,
    asset_type varchar(32) not null,
    asset_scope_id varchar(64),
    asset_uuid uuid,
    asset_url varchar(2048),
    create_time timestamp(6) not null
);
