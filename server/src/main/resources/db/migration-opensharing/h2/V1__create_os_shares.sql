    -- OpenSharing's tables, on UC's database where server.opensharing.enabled is set: the schema
    -- of OpenSharing's own V1 migration, recorded in os_schema_history. One statement per step,
    -- the tables in foreign-key order.

    create table if not exists os_shares (
        created_at timestamp(6) with time zone not null,
        updated_at timestamp(6) with time zone not null,
        id uuid not null,
        comment varchar(65536),
        display_name varchar(255),
        name varchar(255) not null,
        owner_id varchar(255) not null,
        primary key (id),
        constraint uk_shares_name unique (name)
    );
