-- The SCIM type of the user's email, such as work or home; null for a user stored before
-- email types were kept.
ALTER TABLE uc_users ADD COLUMN email_type varchar(255);
