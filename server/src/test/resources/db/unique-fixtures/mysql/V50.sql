INSERT INTO uc_users (id, name, email, link_issuer, link_claim, link_value) VALUES
  (UNHEX('00000000000000000000000000000001'), 'a', 'a@localhost', 'https://idp', 'sub', 'u1'),
  (UNHEX('00000000000000000000000000000002'), 'b', 'b@localhost', 'https://idp', 'sub', 'u1'),
  (UNHEX('00000000000000000000000000000003'), 'c', 'c@localhost', 'https://idp', 'sub', 'u2'),
  (UNHEX('00000000000000000000000000000004'), 'd', 'd@localhost', NULL, NULL, NULL),
  (UNHEX('00000000000000000000000000000005'), 'e', 'e@localhost', NULL, NULL, NULL);
