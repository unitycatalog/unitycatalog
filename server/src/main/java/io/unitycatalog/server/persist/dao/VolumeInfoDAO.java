package io.unitycatalog.server.persist.dao;

import static io.unitycatalog.server.utils.Constants.MAX_STORAGE_LOCATION_LENGTH;

import io.unitycatalog.server.model.VolumeInfo;
import io.unitycatalog.server.model.VolumeType;
import io.unitycatalog.server.utils.NormalizedURL;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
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
    name = "uc_volumes",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_volumes_schema_id_name_key",
          columnNames = {"schema_id", "name"})
    })
// lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@SuperBuilder
@EqualsAndHashCode(callSuper = true)
public class VolumeInfoDAO extends IdentifiableDAO {
  @Column(name = "schema_id")
  private UUID schemaId;

  @Column(name = "comment", length = 65536)
  private String comment;

  @Column(name = "storage_location", length = MAX_STORAGE_LOCATION_LENGTH)
  private String storageLocation;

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

  @Column(name = "volume_type")
  private String volumeType;

  public VolumeInfo toVolumeInfo(String catalogName, String schemaName) {
    return new VolumeInfo()
        .volumeId(getId().toString())
        .name(getName())
        .catalogName(catalogName)
        .schemaName(schemaName)
        .fullName(catalogName + "." + schemaName + "." + getName())
        .comment(comment)
        .storageLocation(NormalizedURL.normalize(storageLocation))
        .owner(owner)
        .createdAt(createdAt.getTime())
        .createdBy(createdBy)
        .updatedAt(updatedAt != null ? updatedAt.getTime() : null)
        .updatedBy(updatedBy)
        .volumeType(VolumeType.valueOf(volumeType));
  }
}
