package io.unitycatalog.server.persist.dao;

import static io.unitycatalog.server.utils.Constants.MAX_MODEL_LOCATION_LENGTH;

import io.unitycatalog.server.model.RegisteredModelInfo;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Index;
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

// Hibernate annotations
@Entity
@DynamicUpdate
@Table(
    name = "uc_registered_models",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_registered_models_schema_id_name_key",
          columnNames = {"schema_id", "name"})
    },
    indexes = {
      @Index(name = "uc_registered_models_name_idx", columnList = "name"),
    })
// Lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@SuperBuilder
public class RegisteredModelInfoDAO extends IdentifiableDAO {
  @Column(name = "schema_id")
  private UUID schemaId;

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

  @Column(name = "comment", length = 65535)
  private String comment;

  @Column(name = "url", length = MAX_MODEL_LOCATION_LENGTH)
  private String url;

  @Column(name = "max_version_number")
  private Long maxVersionNumber;

  public static RegisteredModelInfoDAO from(RegisteredModelInfo registeredModelInfo) {
    return RegisteredModelInfoDAO.builder()
        .id(UUID.fromString(registeredModelInfo.getId()))
        .name(registeredModelInfo.getName())
        .comment(registeredModelInfo.getComment())
        .owner(registeredModelInfo.getOwner())
        .createdAt(
            registeredModelInfo.getCreatedAt() != null
                ? new Date(registeredModelInfo.getCreatedAt())
                : new Date())
        .createdBy(registeredModelInfo.getCreatedBy())
        .updatedAt(
            registeredModelInfo.getUpdatedAt() != null
                ? new Date(registeredModelInfo.getUpdatedAt())
                : null)
        .updatedBy(registeredModelInfo.getUpdatedBy())
        .url(registeredModelInfo.getStorageLocation())
        .build();
  }

  public RegisteredModelInfo toRegisteredModelInfo() {
    RegisteredModelInfo registeredModelInfo =
        new RegisteredModelInfo()
            .id(getId().toString())
            .name(getName())
            .storageLocation(url)
            .comment(comment)
            .owner(owner)
            .createdAt(createdAt != null ? createdAt.getTime() : null)
            .createdBy(createdBy)
            .updatedAt(updatedAt != null ? updatedAt.getTime() : null)
            .updatedBy(updatedBy);
    return registeredModelInfo;
  }
}
