package io.unitycatalog.server.persist.dao;

import static io.unitycatalog.server.utils.Constants.MAX_STORAGE_LOCATION_LENGTH;

import io.unitycatalog.server.model.SchemaInfo;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.time.Instant;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;
import org.hibernate.annotations.DynamicUpdate;

@Entity
@DynamicUpdate
@Table(
    name = "uc_schemas",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_schemas_catalog_id_name_key",
          columnNames = {"catalog_id", "name"})
    })
// Lombok
@Getter
@Setter
@SuperBuilder
@AllArgsConstructor
@NoArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class SchemaInfoDAO extends IdentifiableDAO {
  /** The length of the comment column, varchar(65536) on H2 and PostgreSQL. */
  public static final int MAX_COMMENT_LENGTH = 65536;

  @Column(name = "catalog_id")
  private UUID catalogId;

  @Column(name = "comment", length = MAX_COMMENT_LENGTH)
  private String comment;

  @Column(name = "owner")
  private String owner;

  @Column(name = "created_at")
  private Date createdAt;

  @Column(name = "created_by")
  private String createdBy;

  @Column(name = "updated_at")
  private Date updatedAt;

  @Column(name = "updated_by")
  private String updatedBy;

  @Column(name = "storage_root", length = MAX_STORAGE_LOCATION_LENGTH)
  private String storageRoot;

  @Column(name = "storage_location", length = MAX_STORAGE_LOCATION_LENGTH)
  private String storageLocation;

  public static SchemaInfoDAO from(SchemaInfo schemaInfo) {
    return SchemaInfoDAO.builder()
        .id(schemaInfo.getSchemaId() != null ? UUID.fromString(schemaInfo.getSchemaId()) : null)
        .name(schemaInfo.getName())
        .comment(schemaInfo.getComment())
        .owner(schemaInfo.getOwner())
        .createdAt(
            schemaInfo.getCreatedAt() != null
                ? Date.from(Instant.ofEpochMilli(schemaInfo.getCreatedAt()))
                : new Date())
        .createdBy(schemaInfo.getCreatedBy())
        .updatedAt(
            schemaInfo.getUpdatedAt() != null
                ? Date.from(Instant.ofEpochMilli(schemaInfo.getUpdatedAt()))
                : null)
        .updatedBy(schemaInfo.getUpdatedBy())
        .storageRoot(schemaInfo.getStorageRoot())
        .storageLocation(schemaInfo.getStorageLocation())
        .build();
  }

  public SchemaInfo toSchemaInfo() {
    return new SchemaInfo()
        .schemaId(getId().toString())
        .name(getName())
        .comment(getComment())
        .owner(getOwner())
        .createdAt(getCreatedAt().getTime())
        .createdBy(getCreatedBy())
        .updatedAt(getUpdatedAt() != null ? getUpdatedAt().getTime() : null)
        .updatedBy(getUpdatedBy())
        .storageRoot(getStorageRoot())
        .storageLocation(getStorageLocation());
  }
}
