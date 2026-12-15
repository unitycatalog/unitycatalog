package io.unitycatalog.server.persist.model;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;

/**
 * The kinds of entity a tag can be assigned to, by the plural {@code entity_type} the tag
 * assignment API names them with. The value is also what a tag assignment row stores, so a value
 * can be added but never renamed.
 */
public enum TagEntityType {
  CATALOGS("catalogs"),
  SCHEMAS("schemas"),
  TABLES("tables"),
  // A column has no id of its own: its tags are stored against its table's id and its name.
  COLUMNS("columns"),
  VOLUMES("volumes");

  private final String value;

  TagEntityType(String value) {
    this.value = value;
  }

  public String getValue() {
    return value;
  }

  /**
   * @throws BaseException with INVALID_ARGUMENT for a value that names no supported entity type, so
   *     that an unknown type fails closed
   */
  public static TagEntityType fromValue(String value) {
    for (TagEntityType type : values()) {
      if (type.value.equals(value)) {
        return type;
      }
    }
    throw new BaseException(
        ErrorCode.INVALID_ARGUMENT,
        "Unsupported entity_type '"
            + value
            + "'; expected one of catalogs, schemas, tables, columns, volumes.");
  }
}
