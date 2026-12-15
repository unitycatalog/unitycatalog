package io.unitycatalog.server.service.iceberg;

import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Builds the per-table FileIO configuration (credentials, region, etc.) returned to clients in the
 * Iceberg REST catalog's loadTable {@code config} field.
 */
public class TableConfigService {
  private final FileOperations fileOperations;

  public TableConfigService(FileOperations fileOperations) {
    this.fileOperations = fileOperations;
  }

  /**
   * Builds credentials from the location persisted in the UC table DAO, looking up its external
   * location and credential. A caller that already read those, as {@code loadTable} and
   * registration do, uses the overload that takes them.
   *
   * @param credentialsEndpoint path of this table's loadCredentials endpoint, relative to the
   *     catalog URI, so a client can renew the credentials before they expire
   */
  public Map<String, String> getTableConfig(
      NormalizedURL tableLocation,
      Set<CredentialContext.Privilege> privileges,
      String credentialsEndpoint) {
    return fileOperations.getFileIOConfig(
        tableLocation, privileges, Optional.of(credentialsEndpoint));
  }

  /**
   * Builds credentials from a location and credential the caller already read, without another
   * lookup: {@code loadTable} reads them with the table, and registration checks them before
   * insertion. Registration must also validate the metadata-derived table location against its
   * authorized boundary.
   *
   * @param tableLocation the table directory
   * @param privileges the storage privileges already authorized for the caller
   * @param credentialsEndpoint the table's credential-renewal endpoint, relative to the catalog URI
   * @param credential the location and credential read by the caller, or empty for local storage or
   *     per-bucket configuration
   * @return the client's FileIO configuration
   */
  public Map<String, String> getTableConfig(
      NormalizedURL tableLocation,
      Set<CredentialContext.Privilege> privileges,
      String credentialsEndpoint,
      Optional<LocationCredential> credential) {
    return fileOperations.getFileIOConfig(
        tableLocation, privileges, Optional.of(credentialsEndpoint), credential);
  }
}
