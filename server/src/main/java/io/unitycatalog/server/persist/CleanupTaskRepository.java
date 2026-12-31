package io.unitycatalog.server.persist;

import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.utils.ValidationUtils;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;

/** Stores storage cleanup tasks; {@link StorageCleanupTaskRepository} is the database one. */
public interface CleanupTaskRepository {
  /**
   * A leased task. {@code storageRoot} is the original adoption boundary for REGISTERED_TABLE;
   * other resource types leave it null.
   */
  record Claim(
      ManagedResourceType resourceType,
      UUID resourceId,
      String storageLocation,
      UUID leaseToken,
      String storageRoot) {}

  record CleanupFailureReport(String sanitizedError, Duration retryBackoff) {
    public CleanupFailureReport {
      Objects.requireNonNull(sanitizedError, "sanitizedError");
      Objects.requireNonNull(retryBackoff, "retryBackoff");
      ValidationUtils.checkArgument(!retryBackoff.isNegative(), "Retry backoff cannot be negative");
    }
  }

  /**
   * Creates a cleanup task in the caller's current database transaction. If the resource deletion
   * or task creation fails, both changes are rolled back. The task keeps the deleted resource's ID
   * and name.
   */
  StorageCleanupTaskDAO create(
      Session session,
      ManagedResourceType resourceType,
      UUID resourceId,
      String resourceName,
      String storageLocation);

  /**
   * Claims one retention-eligible task with no live lease. An empty result means no task was ready
   * or another worker won the conditional claim.
   */
  Optional<Claim> claim(Duration leaseDuration, Duration initialDelay);

  /**
   * Releases a matching live lease and waits for its retry delay. Returns false when the worker no
   * longer owns a live lease.
   */
  boolean reportFailure(UUID resourceId, UUID leaseToken, CleanupFailureReport report);

  /**
   * Completes a task, whose files were deleted or are abandoned, only while the matching lease is
   * live. Registered-table tasks retain a permanent directory reservation; other tasks are deleted.
   * Returns false when ownership expired or changed.
   */
  boolean finish(UUID resourceId, UUID leaseToken);

  /**
   * Drops the pending tasks that kept this credential, in the caller's transaction, since they
   * can't succeed once it is deleted. Their files stay. A registered table's task is completed
   * instead, which keeps its directory reserved. A task with a lease token is left alone, even if
   * its lease expired, as a worker may still be deleting files; if that attempt does not finish it,
   * the next one abandons it.
   *
   * @return the storage locations whose files are left behind
   */
  List<String> abandonForCredential(Session session, UUID credentialId);
}
