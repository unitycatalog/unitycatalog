package io.unitycatalog.server.persist.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;

/**
 * Single entry point for all storage/file access in the server. Covers both directory lifecycle
 * management for managed storage locations (create/delete) and credential-vended Iceberg {@link
 * FileIO} construction used by the Iceberg REST catalog. The default implementation is {@link
 * FileOperationsImpl}; tests may wrap it to redirect cloud storage to the local filesystem.
 */
public interface FileOperations {

  /** Delete entire directory recursively. Note that currently it does nothing for cloud FS */
  static void deleteDirectory(NormalizedURL url) {
    switch (UriScheme.fromURI(url.toUri())) {
      // Directory deletion for local paths is handled by SimpleLocalFileIO.
      case FILE, NULL -> SimpleLocalFileIO.deleteDirectory(url.toString());
      // Currently we can NOT delete the path in cloud storage. We will update this in future
      // when UC OSS begins using the hadoopfs libraries.
      case S3 -> {}
      case GS -> {}
      case ABFS, ABFSS -> {}
    }
  }

  /** Create a directory for storage location. Note that currently it does nothing for cloud FS */
  static void createStorageLocationDir(NormalizedURL url) {
    switch (UriScheme.fromURI(url.toUri())) {
      case FILE, NULL -> createLocalDirectory(url);
      // Currently we can NOT create the directory in cloud storage. We will update this in future
      // when UC OSS begins using the hadoopfs libraries.
      case S3 -> {}
      case GS -> {}
      case ABFS, ABFSS -> {}
    }
  }

  private static void createLocalDirectory(NormalizedURL url) {
    Path dirPath = Paths.get(url.toUri());
    // Never create a directory at a symbolic link (see SimpleLocalFileIO).
    if (SimpleLocalFileIO.existsRejectingLink(dirPath, url.toString())) {
      throw new BaseException(ErrorCode.ALREADY_EXISTS, "Directory already exists: " + dirPath);
    }
    // Create the directory
    try {
      Files.createDirectories(dirPath);
    } catch (IOException e) {
      throw new BaseException(ErrorCode.INTERNAL, "Failed to create directory: " + dirPath, e);
    }
  }

  /**
   * Returns an Iceberg {@link FileIO} for reading under the given location. Cloud paths are served
   * with credentials vended for the location; the concrete FileIO is chosen by the implementation.
   *
   * @param rootPath the root location of the data entity (e.g. a table location), not a file under
   *     it. A local FileIO rejects paths outside it and paths through symbolic links at or below it
   *     (see {@link SimpleLocalFileIO}).
   */
  default FileIO getFileIO(NormalizedURL rootPath) {
    return getFileIO(rootPath, CredentialContext.READ_ONLY);
  }

  /**
   * Returns a FileIO configured for the requested storage privileges.
   *
   * @param rootPath the root location of the data entity, as for {@link #getFileIO(NormalizedURL)}
   * @param privileges the storage privileges the FileIO needs
   */
  FileIO getFileIO(NormalizedURL rootPath, Set<CredentialContext.Privilege> privileges);

  /**
   * Builds registration FileIO from the checked credential snapshot without another lookup.
   *
   * @param rootPath the checked root directory for storage reads
   * @param privileges the required storage privileges
   * @param credential the checked payload, or empty for local storage or per-bucket configuration
   * @return a FileIO that the caller closes after reading
   */
  FileIO getFileIO(
      NormalizedURL rootPath,
      Set<CredentialContext.Privilege> privileges,
      Optional<LocationCredential> credential);

  /**
   * Returns fresh, write-enabled prefix operations sharing the attempt's cancellation checks.
   *
   * <p>Cloud cleanup uses the provider's default request settings. Cancellation is checked between
   * batches and does not impose a timeout on an in-flight storage call.
   *
   * @param rootPath the root location of the data entity to clean up, as for {@link
   *     #getFileIO(NormalizedURL)}
   * @param resourceId the ID of the dropped object, which the audit record of the credential names
   * @param deadline the cancellation checks shared with the cleanup attempt
   */
  SupportsPrefixOperations getCleanupFileIO(
      NormalizedURL rootPath, UUID resourceId, CooperativeDeadline deadline);

  /**
   * Opens cleanup operations for an adopted directory. Local ancestor checks start at the trusted
   * boundary saved during registration, rather than trusting the directory's current ancestors.
   */
  default SupportsPrefixOperations getRegisteredCleanupFileIO(
      NormalizedURL rootPath,
      NormalizedURL storageRoot,
      UUID resourceId,
      CooperativeDeadline deadline) {
    if (storageRoot == null || !ExternalLocationUtils.isStrictSubpath(rootPath, storageRoot)) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "Registered cleanup requires its original storage boundary.");
    }
    if (UriScheme.fromURI(rootPath.toUri()) == UriScheme.FILE) {
      return new SimpleLocalFileIO(Paths.get(storageRoot.toUri()), deadline);
    }
    return getCleanupFileIO(rootPath, resourceId, deadline);
  }

  /**
   * Builds the Iceberg FileIO configuration (credentials, region, token expiry) for the given
   * location by vending temporary storage credentials for it. Returns an empty map for local
   * (file://) paths, which need no cloud credentials.
   *
   * @param path the normalized storage location to vend credentials and build config for
   */
  default Map<String, String> getFileIOConfig(NormalizedURL path) {
    return getFileIOConfig(path, CredentialContext.READ_ONLY);
  }

  /** Builds FileIO configuration using the requested storage privileges. */
  default Map<String, String> getFileIOConfig(
      NormalizedURL path, Set<CredentialContext.Privilege> privileges) {
    return getFileIOConfig(path, privileges, Optional.empty());
  }

  /**
   * Builds FileIO configuration handed to a client, with credentials recorded as vended for the
   * client. The server's own reads and writes go through {@link #getFileIO} instead.
   *
   * <p>The endpoint tells a REST client where to renew the vended credentials. Iceberg's clients
   * resolve it against their catalog URI.
   *
   * @param credentialsEndpoint path of the loadCredentials endpoint for this table, relative to the
   *     catalog URI, or empty when the client is not told where to renew
   */
  Map<String, String> getFileIOConfig(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      Optional<String> credentialsEndpoint);

  /**
   * Builds FileIO configuration handed to a client from a location and credential the caller
   * already read, without another lookup: an Iceberg {@code loadTable} reads them with the table,
   * and registration checks them before insertion.
   *
   * @param path the table location; registration validates it against its authorized boundary
   * @param privileges the required storage privileges
   * @param credentialsEndpoint the client's credential-renewal endpoint, if supplied
   * @param credential the location and credential read by the caller, or empty for local storage or
   *     per-bucket configuration
   * @return the client's FileIO configuration, or an empty map for local storage
   */
  Map<String, String> getFileIOConfig(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      Optional<String> credentialsEndpoint,
      Optional<LocationCredential> credential);
}
