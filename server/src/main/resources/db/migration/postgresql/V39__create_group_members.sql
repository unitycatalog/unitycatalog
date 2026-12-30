create table uc_group_members (
    group_id uuid not null,
    user_id uuid not null,
    constraint uc_group_members_pkey primary key (group_id, user_id)
);
