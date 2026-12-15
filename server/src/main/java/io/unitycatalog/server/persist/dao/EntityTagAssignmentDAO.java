package io.unitycatalog.server.persist.dao;

import io.unitycatalog.server.model.EntityTagAssignment;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import org.hibernate.annotations.UuidGenerator;

/**
 * A tag assigned to an entity. The row is keyed by the entity's id, not its name, so it stays with
 * the entity across renames. A column's tags are stored against its table's id and the column's
 * name, in {@code columnName}; for every other entity {@code columnName} is {@code ""}, never null,
 * because the unique constraint treats nulls as distinct on every supported database.
 */
@Entity
@Table(
    name = "uc_entity_tag_assignments",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_entity_tag_assignments_key",
          columnNames = {"entity_id", "entity_type", "column_name", "tag_key"})
    })
// Lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@ToString
@Builder
public class EntityTagAssignmentDAO {
  public static final int MAX_TAG_LENGTH = 256;
  // Wide enough for every TagEntityType value, and short enough that the unique key fits MySQL's
  // 3,072-byte key limit.
  public static final int MAX_ENTITY_TYPE_LENGTH = 32;
  public static final int MAX_COLUMN_NAME_LENGTH = 255;

  @Id
  @UuidGenerator
  @Column(name = "id", updatable = false, nullable = false)
  private UUID id;

  @Column(name = "entity_id", nullable = false)
  private UUID entityId;

  @Column(name = "entity_type", nullable = false, length = MAX_ENTITY_TYPE_LENGTH)
  private String entityType;

  @Column(name = "column_name", nullable = false, length = MAX_COLUMN_NAME_LENGTH)
  private String columnName;

  @Column(name = "tag_key", nullable = false, length = MAX_TAG_LENGTH)
  private String tagKey;

  @Column(name = "tag_value", nullable = false, length = MAX_TAG_LENGTH)
  private String tagValue;

  @Column(name = "updated_at")
  private Date updatedAt;

  @Column(name = "updated_by")
  private String updatedBy;

  /** The API model of this row, for an entity of {@code entityType} named {@code entityName}. */
  public EntityTagAssignment toEntityTagAssignment(String entityType, String entityName) {
    return new EntityTagAssignment()
        .entityType(entityType)
        .entityName(entityName)
        .tagKey(tagKey)
        .tagValue(tagValue)
        .updateTime(updatedAt != null ? updatedAt.toInstant().toString() : null)
        .updatedBy(updatedBy);
  }
}
