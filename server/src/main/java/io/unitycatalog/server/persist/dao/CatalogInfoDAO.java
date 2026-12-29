package io.unitycatalog.server.persist.dao;

import static io.unitycatalog.server.utils.Constants.MAX_STORAGE_LOCATION_LENGTH;

import io.unitycatalog.server.model.CatalogInfo;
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
    name = "uc_catalogs",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_catalogs_name_key",
          columnNames = {"name"})
    })
// Lombok
@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@SuperBuilder
@EqualsAndHashCode(callSuper = true)
public class CatalogInfoDAO extends IdentifiableDAO {
  @Column(name = "comment", length = 65536)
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

  public static CatalogInfoDAO from(CatalogInfo catalogInfo) {
    return CatalogInfoDAO.builder()
        .id(catalogInfo.getId() != null ? UUID.fromString(catalogInfo.getId()) : null)
        .name(catalogInfo.getName())
        .comment(catalogInfo.getComment())
        .owner(catalogInfo.getOwner())
        .createdAt(
            catalogInfo.getCreatedAt() != null
                ? Date.from(Instant.ofEpochMilli(catalogInfo.getCreatedAt()))
                : new Date())
        .createdBy(catalogInfo.getCreatedBy())
        .updatedAt(
            catalogInfo.getUpdatedAt() != null
                ? Date.from(Instant.ofEpochMilli(catalogInfo.getUpdatedAt()))
                : null)
        .updatedBy(catalogInfo.getUpdatedBy())
        .storageRoot(catalogInfo.getStorageRoot())
        .storageLocation(catalogInfo.getStorageLocation())
        .build();
  }

  public CatalogInfo toCatalogInfo() {
    return new CatalogInfo()
        .id(getId().toString())
        .name(getName())
        .comment(comment)
        .owner(owner)
        .createdAt(createdAt.getTime())
        .createdBy(createdBy)
        .updatedAt(updatedAt != null ? updatedAt.getTime() : null)
        .updatedBy(updatedBy)
        .storageRoot(storageRoot)
        .storageLocation(storageLocation);
  }
}
