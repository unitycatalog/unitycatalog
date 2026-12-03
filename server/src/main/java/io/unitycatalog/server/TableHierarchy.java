package io.unitycatalog.server;

import java.util.UUID;

/** Table and parent identities and canonical names captured in the same lookup. */
public record TableHierarchy(
    UUID tableId,
    UUID catalogId,
    UUID schemaId,
    String tableName,
    String catalogName,
    String schemaName) {}
