package io.unitycatalog.server.migrate;

import java.util.List;

/**
 * Lower-cases the names of the Unity Catalog objects that shares include. The names that
 * OpenSharing stores are now written lower-case, and it finds an object by its exact stored name,
 * so one stored before is found only once it is lower-case too. Each part of a full name is
 * lower-cased on its own, as the Unity Catalog steps lower-cased each stored name. It adds no key.
 */
public final class V9__opensharing_lowercase_shared_object_names extends UniqueKeyMigration {
  public V9__opensharing_lowercase_shared_object_names() {
    // No key is added, but a share's objects are unique by name: the declaration says how
    // --fix-duplicates repairs two objects of one share that differ only in case.
    super(
        new Key(
            "os_shared_data_objects",
            List.of("full_name"),
            List.of("full_name"),
            "full_name",
            "shared-object-name",
            // The fixer repairs the covering key (share_id, type, full_name), whose rows share one
            // share.
            /* describe= */ null,
            /* unique= */ false));
  }
}
