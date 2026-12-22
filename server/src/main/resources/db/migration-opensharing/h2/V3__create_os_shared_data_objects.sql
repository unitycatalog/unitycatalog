    -- os_shared_data_objects references os_shares.

    create table if not exists os_shared_data_objects (
        created_at timestamp(6) with time zone not null,
        updated_at timestamp(6) with time zone not null,
        source_format varchar(255),
        -- 32 wide on every database, so that the alias key fits MySQL's 3072-byte index limit.
        type varchar(32) not null,
        id uuid not null,
        share_id uuid not null,
        full_name varchar(512) not null,
        storage_location varchar(2048),
        auxiliary_locations varchar(8192),
        shared_as_schema varchar(255) not null,
        shared_as_name varchar(255) not null,
        source_asset_id varchar(255),
        primary key (id),
        constraint uk_shared_objects_source unique (share_id, type, full_name),
        constraint uk_shared_objects_alias
            unique (share_id, type, shared_as_schema, shared_as_name),
        constraint fk_shared_objects_share foreign key (share_id) references os_shares (id)
    );
