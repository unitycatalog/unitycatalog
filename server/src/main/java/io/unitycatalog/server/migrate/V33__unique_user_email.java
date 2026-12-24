package io.unitycatalog.server.migrate;

import java.util.List;

/**
 * Lower-cases {@code uc_users.email} and makes it unique, so a user is one row however the IdP
 * cases the address. An upgrade refuses while two users' emails differ only in case, and {@code
 * --fix-duplicates} renames one of them.
 */
public final class V33__unique_user_email extends UniqueKeyMigration {
  public V33__unique_user_email() {
    super(
        new Key(
            "uc_users",
            List.of("email"),
            List.of("email"),
            "email",
            "email",
            // The first column labels the group; ? is the row's id.
            "SELECT email, name, external_id, state, created_at FROM uc_users WHERE id = ?"));
  }
}
