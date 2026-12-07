ALTER TABLE uc_users ADD CONSTRAINT uc_users_link_key UNIQUE (link_issuer, link_claim, link_value);
