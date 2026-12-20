package io.unitycatalog.server.service.credential;

import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.utils.NormalizedURL;
import java.util.Optional;
import java.util.Set;

/** Vends temporary cloud storage credentials for accessing data at specific paths. */
public interface StorageCredentialVendor {
  /**
   * Vends temporary credentials for accessing the specified storage path. Authorization must
   * already be checked by the caller.
   *
   * @param path the normalized storage location URL (e.g., s3://bucket/path)
   * @param privileges the set of privileges required (SELECT, UPDATE)
   * @param use who the credential is for. It labels the audit record, and a credential the server
   *     uses itself always carries usable keys, even when the path's storage credential vends no
   *     keys to clients. Pass {@link CredentialUse#CLIENT} for a credential returned to the API
   *     caller.
   * @return temporary credentials scoped to the requested path and privileges
   */
  TemporaryCredentials vendCredential(
      NormalizedURL path, Set<CredentialContext.Privilege> privileges, CredentialUse use);

  /**
   * Vends credentials from a checked snapshot without another database lookup. An empty snapshot
   * selects per-bucket configuration. The caller must validate its storage boundary and binding.
   *
   * @param path the authorized storage path
   * @param privileges the required storage privileges
   * @param use who will use the credential, as for the lookup-based overload
   * @param credential the checked location and credential, or empty for per-bucket configuration
   * @return temporary credentials scoped to the path and privileges
   */
  TemporaryCredentials vendCredential(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      CredentialUse use,
      Optional<LocationCredential> credential);
}
