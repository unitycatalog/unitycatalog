package io.unitycatalog.server.persist.dao;

import io.unitycatalog.server.persist.ManagedResourceType;
import jakarta.persistence.AttributeOverride;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;

/** A cleanup task or completed directory reservation, keyed by the deleted resource's ID. */
@Entity
@Table(
    name = "uc_storage_cleanup_tasks",
    indexes = {
      @Index(name = "uc_storage_cleanup_tasks_deleted_idx", columnList = "deleted_at"),
      @Index(name = "uc_storage_cleanup_tasks_lease_idx", columnList = "lease_expires_at"),
      @Index(name = "uc_storage_cleanup_tasks_credential_idx", columnList = "credential_id")
    })
@AttributeOverride(
    name = "id",
    column = @Column(name = "resource_id", updatable = false, nullable = false))
@Getter
@Setter
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class StorageCleanupTaskDAO extends IdentifiableDAO {
  @Enumerated(EnumType.STRING)
  @Column(name = "resource_type", nullable = false)
  private ManagedResourceType resourceType;

  @Column(name = "storage_location", length = 4096, nullable = false)
  private String storageLocation;

  /** The trusted boundary for an adopted directory; absent for ID-allocated resources. */
  @Column(name = "storage_root", length = 4096)
  private String storageRoot;

  @Column(name = "deleted_at", nullable = false)
  private Date deletedAt;

  /** Completed registered-table cleanup; its directory stays reserved against stale deletes. */
  @Column(name = "completed_at")
  private Date completedAt;

  /** Active lease expiry when a token exists; earliest retry time otherwise. */
  @Column(name = "lease_expires_at")
  private Date leaseExpiresAt;

  @Column(name = "lease_token")
  private UUID leaseToken;

  @Column(name = "failure_count", nullable = false)
  private int failureCount;

  @Column(name = "last_error", length = 2048)
  private String lastError;

  /**
   * The storage credential to clean up with when no external location covers the storage location.
   * Set, with the two fields below, when the covering external location is deleted or moved away
   * with force. An ID rather than a copy, so a rotated credential still applies.
   *
   * <p>Not a foreign key: the ID stays when the credential is deleted with force, so that a cleanup
   * still running then is abandoned on its next attempt, rather than fall back to the server's own
   * configuration.
   */
  @Column(name = "credential_id")
  private UUID credentialId;

  /** The endpoint of the location that was deleted or moved away; null unless S3-compatible. */
  @Column(name = "endpoint", length = ExternalLocationDAO.MAX_ENDPOINT_LENGTH)
  private String endpoint;

  /** The path style of the location that was deleted or moved away; null unless S3-compatible. */
  @Column(name = "path_style_access")
  private Boolean pathStyleAccess;
}
