package io.unitycatalog.server.persist.dao;

import static io.unitycatalog.server.utils.Constants.MAX_EXTERNAL_LOCATION_URL_LENGTH;

import io.unitycatalog.server.model.ExternalLocationInfo;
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

@Entity
@DynamicUpdate
@Table(
    name = "uc_external_locations",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_external_locations_name_key",
          columnNames = {"name"})
    },
    indexes = {
      @Index(name = "idx_url", columnList = "url"),
      @Index(name = "idx_credential_id", columnList = "credential_id"),
    })
// Lombok
@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@SuperBuilder
@EqualsAndHashCode(callSuper = true)
public class ExternalLocationDAO extends IdentifiableDAO {

  @Column(name = "url", length = MAX_EXTERNAL_LOCATION_URL_LENGTH, nullable = false)
  private String url;

  @Column(name = "comment", length = 65536)
  private String comment;

  @Column(name = "owner")
  private String owner;

  @Column(name = "credential_id", nullable = false)
  private UUID credentialId;

  /** The most characters an endpoint may have. */
  public static final int MAX_ENDPOINT_LENGTH = 2048;

  // The S3 endpoint of S3-compatible storage, of at most MAX_ENDPOINT_LENGTH characters. Set
  // exactly when the location is on S3-compatible storage: required with an
  // s3_compatible_access_key credential and refused with another
  // (ExternalLocationRepository#validateForCredential), and kept when the credential is
  // force-deleted.
  @Column(name = "endpoint", length = MAX_ENDPOINT_LENGTH)
  private String endpoint;

  // Whether requests to the endpoint are path-style, false for virtual-hosted; set exactly with the
  // endpoint.
  @Column(name = "path_style_access")
  private Boolean pathStyleAccess;

  @Column(name = "created_at")
  private Date createdAt;

  @Column(name = "created_by")
  private String createdBy;

  @Column(name = "updated_at")
  private Date updatedAt;

  @Column(name = "updated_by")
  private String updatedBy;

  /**
   * @return whether requests to the endpoint are path-style rather than virtual-hosted, or null
   *     without an endpoint
   */
  public Boolean getS3PathStyleAccess() {
    return endpoint == null ? null : Boolean.TRUE.equals(pathStyleAccess);
  }

  public ExternalLocationInfo toExternalLocationInfo(String credentialName) {
    return new ExternalLocationInfo()
        .name(getName())
        .url(getUrl())
        .comment(getComment())
        .owner(getOwner())
        .id(getId() != null ? getId().toString() : null)
        .credentialId(getCredentialId() != null ? getCredentialId().toString() : null)
        .credentialName(credentialName)
        .endpoint(getEndpoint())
        .pathStyleAccess(getS3PathStyleAccess())
        .createdAt(getCreatedAt().getTime())
        .createdBy(getCreatedBy())
        .updatedAt(getUpdatedAt() != null ? getUpdatedAt().getTime() : null)
        .updatedBy(getUpdatedBy());
  }
}
