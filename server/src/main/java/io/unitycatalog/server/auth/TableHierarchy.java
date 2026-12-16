package io.unitycatalog.server.auth;

import java.util.UUID;

/**
 * Table and parent identities and canonical names captured in the same lookup. Used by the {@link
 * UnityCatalogAuthorizer#authorizeResolvedTable} SPI method.
 */
public record TableHierarchy(
    UUID catalogId,
    String catalogName,
    UUID schemaId,
    String schemaName,
    UUID tableId,
    String tableName) {}
