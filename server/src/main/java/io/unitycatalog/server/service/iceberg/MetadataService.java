package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.LocalStorageLocationValidator;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.ZipException;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.InvalidAvroMagicException;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadata.MetadataLogEntry;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Reads and writes Iceberg table metadata for the Iceberg REST catalog. */
public class MetadataService {

  private static final Logger LOGGER = LoggerFactory.getLogger(MetadataService.class);

  private static final Pattern METADATA_FILE_VERSION =
      Pattern.compile("^(?:v)?(\\d+)-?.*\\.metadata\\.json(?:\\.gz)?$");
  // Two or more characters, so a Windows drive letter is not read as a scheme.
  private static final Pattern URI_SCHEME = Pattern.compile("^[a-zA-Z][a-zA-Z0-9+.-]+:");

  private final FileOperations fileOperations;

  public MetadataService(FileOperations fileOperations) {
    this.fileOperations = fileOperations;
  }

  /**
   * Reads metadata only after confirming both the requested file and the table root recorded in the
   * metadata are inside the persisted table location.
   */
  public TableMetadata readTableMetadata(
      NormalizedURL metadataLocation, NormalizedURL persistedTableLocation) {
    validateMetadataLocation(metadataLocation, persistedTableLocation);
    // TODO: cache fileIO
    TableMetadata tableMetadata;
    try (FileIO fileIO = fileOperations.getFileIO(persistedTableLocation)) {
      tableMetadata = TableMetadataParser.read(fileIO, metadataLocation.toString());
    }
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
    return tableMetadata;
  }

  /**
   * Reads existing metadata inside an authorized storage boundary without rewriting it. Checks the
   * discovered directory before traversing retained manifests and their live files; persistence
   * rechecks it. One FileIO uses the checked credential for every read.
   *
   * @param metadataLocation the current metadata file
   * @param storageRoot the authorized storage boundary
   * @param validateTableLocation checks the discovered table directory before manifest reads
   * @param openFileIO opens storage with the checked credential snapshot
   * @return metadata whose retained manifests and live files are inside its table directory
   */
  public TableMetadata readRegistrationMetadata(
      NormalizedURL metadataLocation,
      NormalizedURL storageRoot,
      Consumer<NormalizedURL> validateTableLocation,
      Function<NormalizedURL, FileIO> openFileIO) {
    validateMetadataLocation(metadataLocation, storageRoot);
    metadataLocation.validateNewCloudStoragePath();
    NormalizedURL readLocation = storageRoot;
    if (UriScheme.fromURI(storageRoot.toUri()) != UriScheme.FILE) {
      // The first directory below the boundary covers every possible table root for this file,
      // without requesting credentials for an entire bucket or container.
      readLocation =
          ExternalLocationUtils.getParentPathsList(metadataLocation).stream()
              .filter(parent -> ExternalLocationUtils.isStrictSubpath(parent, storageRoot))
              .min(Comparator.comparingInt(parent -> parent.toUri().getRawPath().length()))
              .orElseThrow(
                  () ->
                      new BaseException(
                          ErrorCode.INVALID_ARGUMENT,
                          "Registration metadata must be inside a table directory."));
    }
    readLocation.validateNewCloudStoragePath();
    CooperativeDeadline.checkRequestCancelled();
    try (FileIO fileIO = openFileIO.apply(readLocation)) {
      TableMetadata metadata = readRegistrationMetadataFile(metadataLocation, fileIO);
      validateRegistrationUuid(metadata, metadataLocation);
      ValidationUtils.checkArgument(
          metadata.location() != null,
          "Iceberg metadata at '%s' needs an explicit table location before registration.",
          metadataLocation);
      NormalizedURL tableLocation =
          registrationLocation(metadata.location(), /* isDirectory= */ true);
      tableLocation.validateNewCloudStoragePath();
      validateMetadataLocation(tableLocation, storageRoot);
      validateMetadataLocation(metadataLocation, tableLocation);
      validateTableMetadataLocation(metadata, tableLocation);
      validateTableLocation.accept(tableLocation);
      TableMetadata validated = validateRegistrationFiles(metadata, tableLocation, fileIO);
      CooperativeDeadline.checkRequestCancelled();
      return validated;
    }
  }

  private static TableMetadata readRegistrationMetadataFile(
      NormalizedURL metadataLocation, FileIO fileIO) {
    CooperativeDeadline.checkRequestCancelled();
    try {
      return TableMetadataParser.read(fileIO, metadataLocation.toString());
    } catch (NotFoundException
        | UncheckedIOException
        | IllegalArgumentException
        | ValidationException e) {
      throw registrationReadFailure("Cannot read Iceberg metadata from " + metadataLocation, e);
    }
  }

  private static void validateRegistrationUuid(
      TableMetadata metadata, NormalizedURL metadataLocation) {
    // REST clients require a table UUID to build commit requirements, including for format v1.
    ValidationUtils.checkArgument(
        metadata.uuid() != null,
        "Iceberg metadata at '%s' must contain table-uuid before registration.",
        metadataLocation);
    try {
      ValidationUtils.checkArgument(
          UUID.fromString(metadata.uuid()).toString().equalsIgnoreCase(metadata.uuid()),
          "Iceberg table-uuid must use the standard UUID representation.");
    } catch (IllegalArgumentException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Iceberg table-uuid must be a valid UUID.", e);
    }
  }

  /** Checks every retained snapshot, including historical data and delete manifests. */
  private TableMetadata validateRegistrationFiles(
      TableMetadata metadata, NormalizedURL tableLocation, FileIO fileIO) {
    for (String property :
        List.of(
            TableProperties.WRITE_METADATA_LOCATION,
            TableProperties.WRITE_DATA_LOCATION,
            TableProperties.WRITE_FOLDER_STORAGE_LOCATION,
            TableProperties.OBJECT_STORE_PATH)) {
      String location = metadata.properties().get(property);
      if (location != null) {
        validateRegistrationLocation(location, tableLocation, /* isDirectory= */ true);
      }
    }
    metadata
        .previousFiles()
        .forEach(
            file ->
                validateRegistrationLocation(file.file(), tableLocation, /* isDirectory= */ false));
    metadata
        .statisticsFiles()
        .forEach(
            file ->
                validateRegistrationLocation(file.path(), tableLocation, /* isDirectory= */ false));
    metadata
        .partitionStatisticsFiles()
        .forEach(
            file ->
                validateRegistrationLocation(file.path(), tableLocation, /* isDirectory= */ false));
    ValidationUtils.checkArgument(
        metadata.spec() != null,
        "Iceberg metadata references unknown default partition spec %s.",
        metadata.defaultSpecId());
    ValidationUtils.checkArgument(
        metadata.sortOrder() != null,
        "Iceberg metadata references unknown default sort order %s.",
        metadata.defaultSortOrderId());
    if (metadata.snapshots().isEmpty()) {
      return metadata;
    }
    Set<String> checkedManifests = new HashSet<>();
    try {
      for (Snapshot snapshot : metadata.snapshots()) {
        CooperativeDeadline.checkRequestCancelled();
        if (snapshot.manifestListLocation() != null) {
          validateRegistrationLocation(
              snapshot.manifestListLocation(), tableLocation, /* isDirectory= */ false);
        }
        for (ManifestFile manifest : snapshot.allManifests(fileIO)) {
          CooperativeDeadline.checkRequestCancelled();
          validateRegistrationLocation(manifest.path(), tableLocation, /* isDirectory= */ false);
          if (checkedManifests.add(manifest.path())) {
            validateRegistrationManifest(metadata, tableLocation, fileIO, manifest);
          }
        }
      }
      // Legacy snapshots cache lazy manifest lists that capture this FileIO. Detach the response
      // while it is open, so response serialization cannot use a closed storage client.
      return TableMetadataParser.fromJson(
          metadata.metadataFileLocation(), TableMetadataParser.toJson(metadata));
    } catch (IOException
        | NotFoundException
        | UncheckedIOException
        | IllegalArgumentException
        | ValidationException
        | AvroRuntimeException e) {
      throw registrationReadFailure("Cannot read Iceberg manifests for " + tableLocation, e);
    }
  }

  private static BaseException registrationReadFailure(String message, Exception failure) {
    // A parse failure may be wrapped in Iceberg's RuntimeIOException. Preserve transport failures
    // as retryable server errors instead of asking the caller to change valid metadata.
    boolean ioFailure = false;
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < 64; depth++, cause = cause.getCause()) {
      if (cause instanceof JsonProcessingException
          || cause instanceof EOFException
          || cause instanceof ZipException
          || cause instanceof InvalidAvroMagicException
          || cause instanceof FileNotFoundException) {
        return new BaseException(ErrorCode.INVALID_ARGUMENT, message, failure);
      }
      ioFailure |= cause instanceof IOException;
    }
    return ioFailure
        ? new BaseException(ErrorCode.UNAVAILABLE, "Failed to access Iceberg storage.", failure)
        : new BaseException(ErrorCode.INVALID_ARGUMENT, message, failure);
  }

  private static void validateRegistrationManifest(
      TableMetadata metadata, NormalizedURL tableLocation, FileIO fileIO, ManifestFile manifest)
      throws IOException {
    ValidationUtils.checkArgument(
        metadata.specsById().containsKey(manifest.partitionSpecId()),
        "Iceberg manifest '%s' references unknown partition spec %s.",
        manifest.path(),
        manifest.partitionSpecId());
    try (ManifestReader<?> reader =
        switch (manifest.content()) {
          case DATA -> ManifestFiles.read(manifest, fileIO, metadata.specsById());
          case DELETES -> ManifestFiles.readDeleteManifest(manifest, fileIO, metadata.specsById());
        }) {
      reader
          .select(List.of("file_path"))
          .forEach(
              file -> {
                CooperativeDeadline.checkRequestCancelled();
                validateRegistrationLocation(
                    file.location(), tableLocation, /* isDirectory= */ false);
              });
    }
  }

  private static void validateRegistrationLocation(
      String path, NormalizedURL tableLocation, boolean isDirectory) {
    NormalizedURL location = registrationLocation(path, isDirectory);
    // Cleanup deletes descendants of the table directory, so only directory properties may equal
    // it.
    ValidationUtils.checkArgument(
        isDirectory
            ? ExternalLocationUtils.stillCovers(tableLocation, location)
            : ExternalLocationUtils.isStrictSubpath(location, tableLocation),
        "Iceberg registration location ('%s') must be %s the table location ('%s').",
        location,
        isDirectory ? "at or below" : "strictly below",
        tableLocation);
  }

  /** Validates the raw registration pointer before normalization can change its object key. */
  public static NormalizedURL registrationMetadataLocation(String path) {
    return registrationLocation(path, /* isDirectory= */ false);
  }

  /** Cloud object keys must retain the spelling that FileIO reads and cleanup deletes. */
  private static NormalizedURL registrationLocation(String path, boolean isDirectory) {
    NormalizedURL location = requireReadableLocation(path);
    if (URI_SCHEME.matcher(path).find()) {
      LocalStorageLocationValidator.validateCanonicalLocalLocation(location);
    }
    UriScheme scheme = UriScheme.fromURI(location.toUri());
    if (scheme != UriScheme.FILE) {
      location.validateNewCloudStoragePath();
      ValidationUtils.checkArgument(
          !location.toUri().getRawPath().contains("%"),
          "Iceberg registration paths must not contain percent escapes: %s",
          path);
      ValidationUtils.checkArgument(
          path.equals(location.toString()) || (isDirectory && path.equals(location + "/")),
          "Iceberg registration location ('%s') must use its canonical cloud object path.",
          path);
    }
    return location;
  }

  /** Writes metadata only within the table location persisted by UC. */
  public void writeTableMetadata(
      TableMetadata tableMetadata,
      NormalizedURL metadataLocation,
      NormalizedURL persistedTableLocation) {
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
    validateMetadataLocation(metadataLocation, persistedTableLocation);
    metadataLocation.validateCloudStoragePath();
    try (FileIO fileIO =
        fileOperations.getFileIO(persistedTableLocation, CredentialContext.READ_WRITE)) {
      // The name is unique (UUID). TableMetadataParser.write uses OutputFile.create(), whose
      // existence check is a HEAD; some S3-compatible storage answers HEAD of a missing key with
      // 403 under a vended session that grants s3:ListBucket only with s3:prefix.
      // validateCloudStoragePath() rejects cloud queries/fragments that S3FileIO would cut from
      // the key, so the UUID file name yields a unique object key.
      TableMetadataParser.overwrite(
          tableMetadata, fileIO.newOutputFile(metadataLocation.toString()));
    }
  }

  /**
   * For local file locations, pre-creates the table's directory layout so staged creates can write
   * data and manifest files before the first metadata commit. Object stores have no directories.
   * Prepares the directories only after validating the table's client-supplied locations, including
   * a cloud {@code write.metadata.path} that the first commit would later write.
   */
  public void prepareTableLocation(
      TableMetadata tableMetadata, NormalizedURL persistedTableLocation) {
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
    // Staged create returns credentials after this call. Reject a cloud write.metadata.path with a
    // query or fragment now, so the first commit is not the first 400 after the client may have
    // started writing data.
    requireReadableLocation(metadataDirectory(tableMetadata)).validateCloudStoragePath();
    NormalizedURL location = persistedTableLocation;
    // The table location first: creating a directory at a symbolic link is refused, so a linked
    // table location fails here, before metadata/ or data/ could be created through it.
    createStorageLocationDirIfAbsent(location);
    createStorageLocationDirIfAbsent(NormalizedURL.from(location + "/metadata"));
    createStorageLocationDirIfAbsent(NormalizedURL.from(location + "/data"));
  }

  /**
   * Best-effort cleanup of a metadata file whose commit was rejected, such as one that lost a
   * commit race, constrained to the persisted table location.
   */
  public void deleteTableMetadata(
      NormalizedURL metadataLocation, NormalizedURL persistedTableLocation) {
    validateMetadataLocation(metadataLocation, persistedTableLocation);
    try (FileIO fileIO =
        fileOperations.getFileIO(persistedTableLocation, CredentialContext.READ_WRITE)) {
      fileIO.deleteFile(metadataLocation.toString());
    } catch (Exception e) {
      // Orphaned metadata files are harmless; the commit outcome is decided by the catalog. Still
      // log at warn so a persistent cleanup failure (e.g. a credential or permission problem) stays
      // diagnosable rather than being silently swallowed.
      LOGGER.warn("Best-effort cleanup of Iceberg metadata file {} failed", metadataLocation, e);
    }
  }

  /**
   * Best-effort deletion of the metadata files a commit dropped from the table's metadata log, when
   * the committed metadata sets {@link TableProperties#METADATA_DELETE_AFTER_COMMIT_ENABLED}. A
   * REST client leaves this to the catalog. See {@link #planMetadataCleanup} for which files are
   * deleted.
   *
   * @param base the metadata the commit replaced
   * @param committed the metadata the commit stored
   * @param persistedTableLocation the table location every deleted file must be under
   */
  public void deleteRemovedMetadataFiles(
      TableMetadata base, TableMetadata committed, NormalizedURL persistedTableLocation) {
    if (!committed.propertyAsBoolean(
        TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
        TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT)) {
      return;
    }
    MetadataCleanupPlan plan =
        planMetadataCleanup(logFiles(base), logFiles(committed), persistedTableLocation);
    if (!plan.skipped().isEmpty()) {
      LOGGER.warn(
          "Keeping metadata log entries {} that do not name an Iceberg metadata file under {} as"
              + " logged. Delete them from storage yourself if nothing else uses them.",
          plan.skipped(),
          persistedTableLocation);
    }
    if (plan.deletable().isEmpty()) {
      return;
    }
    FileIO fileIO;
    try {
      fileIO = fileOperations.getFileIO(persistedTableLocation, CredentialContext.READ_WRITE);
    } catch (RuntimeException e) {
      LOGGER.warn(
          "Could not open {} to delete the Iceberg metadata files {} that a commit dropped from the"
              + " log. Delete them from storage to reclaim the space.",
          persistedTableLocation,
          plan.deletable(),
          e);
      return;
    }
    // CatalogUtil never throws: it logs the files that fail, by name where the FileIO reports them.
    try (fileIO) {
      CatalogUtil.deleteFiles(fileIO, plan.deletable(), "metadata", /* concurrent= */ false);
    } catch (RuntimeException e) {
      LOGGER.warn(
          "Failed to close the FileIO for {} after a metadata cleanup", persistedTableLocation, e);
    }
  }

  /**
   * The entries a commit dropped from the metadata log that are deleted, and those kept and logged
   * because they do not name an Iceberg metadata file under the table location as logged.
   */
  record MetadataCleanupPlan(List<String> deletable, List<String> skipped) {}

  /**
   * Plans which entries of {@code baseLog} that {@code committedLog} dropped are deleted. Entries
   * are compared by the storage object they name, so a dropped entry is never deleted while the
   * committed log names the same object with another spelling. A dropped entry is deleted only when
   * it names, as logged, an Iceberg metadata file under the table location, and is deleted by its
   * normalized location, which names the same object.
   */
  static MetadataCleanupPlan planMetadataCleanup(
      List<String> baseLog, List<String> committedLog, NormalizedURL persistedTableLocation) {
    Set<String> kept =
        committedLog.stream()
            .map(LogEntry::parse)
            .flatMap(LogEntry::storageObjects)
            .collect(Collectors.toSet());
    Map<Boolean, List<LogEntry>> droppedByDeletable =
        baseLog.stream()
            .distinct()
            .map(LogEntry::parse)
            .filter(entry -> entry.storageObjects().noneMatch(kept::contains))
            .collect(
                Collectors.partitioningBy(
                    entry -> entry.isMetadataFileUnder(persistedTableLocation)));
    return new MetadataCleanupPlan(
        droppedByDeletable.get(true).stream()
            .map(entry -> entry.location().orElseThrow().toString())
            .distinct()
            .toList(),
        droppedByDeletable.get(false).stream().map(LogEntry::file).toList());
  }

  /**
   * A metadata log entry, parsed once.
   *
   * @param location the entry read as a location, or empty if the server can't read it as one
   * @param loggedObject the storage object the entry names as logged
   * @param normalizedObject the storage object its normalized location names, if it has one
   */
  private record LogEntry(
      String file,
      Optional<NormalizedURL> location,
      String loggedObject,
      Optional<String> normalizedObject) {

    static LogEntry parse(String file) {
      Optional<NormalizedURL> location = readLocation(file);
      return new LogEntry(
          file,
          location,
          storageObject(file, location),
          location.map(normalized -> storageObject(normalized.toString(), location)));
    }

    /** The storage objects the entry may name, since a client's FileIO may read it either way. */
    Stream<String> storageObjects() {
      return Stream.concat(Stream.of(loggedObject), normalizedObject.stream());
    }

    /**
     * Whether the entry names an Iceberg metadata file under the table location, and names the same
     * storage object as its normalized location, which is the one checked.
     */
    boolean isMetadataFileUnder(NormalizedURL persistedTableLocation) {
      if (location.isEmpty() || !normalizedObject.orElseThrow().equals(loggedObject)) {
        return false;
      }
      try {
        URI uri = location.get().toUri();
        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
          return false;
        }
        validateMetadataLocation(location.get(), persistedTableLocation);
        return parseMetadataVersion(location.get()) >= 0;
      } catch (BaseException | IllegalArgumentException e) {
        return false;
      }
    }
  }

  /**
   * Reads a log entry as a location. The server logs local metadata files as decoded filesystem
   * paths (see {@link #toIcebergMetadataLocation}), which may hold characters such as a space, '%',
   * '#' or '?' that a URI would escape, so an entry with no URI scheme is read as a path.
   *
   * @return the location, or empty if the entry is not one the server can read
   */
  private static Optional<NormalizedURL> readLocation(String file) {
    if (file == null) {
      return Optional.empty();
    }
    try {
      return Optional.of(
          URI_SCHEME.matcher(file).find()
              ? NormalizedURL.from(file)
              : NormalizedURL.from(Paths.get(file).toAbsolutePath().toUri()));
    } catch (BaseException | IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  private static List<String> logFiles(TableMetadata metadata) {
    return metadata.previousFiles().stream().map(MetadataLogEntry::file).toList();
  }

  /**
   * The storage object a spelling of a location names: the decoded path for a local file, which is
   * what {@link io.unitycatalog.server.persist.utils.SimpleLocalFileIO} opens, and otherwise the
   * spelling up to any query or fragment, where Iceberg's S3 location parsing ends the key. Azure
   * scheme aliases name the same object.
   *
   * @param location the location the spelling reads as, or empty if the server can't read it
   */
  private static String storageObject(String spelling, Optional<NormalizedURL> location) {
    try {
      if (location.isPresent()) {
        URI uri = location.get().toUri();
        if (UriScheme.fromURI(uri) == UriScheme.FILE) {
          return Paths.get(uri).normalize().toString();
        }
      }
    } catch (BaseException | IllegalArgumentException e) {
      // Not a location the server can read, so compare it as an object store key.
    }
    return spelling.split("\\?", -1)[0].split("#", -1)[0].replaceFirst("^abfss:", "abfs:");
  }

  /** The write-metadata directory from table properties, or {@code {location}/metadata}. */
  private static String metadataDirectory(TableMetadata tableMetadata) {
    return tableMetadata
        .properties()
        .getOrDefault(
            TableProperties.WRITE_METADATA_LOCATION, tableMetadata.location() + "/metadata");
  }

  /** Builds the location of the next metadata file, following Iceberg's naming scheme. */
  private static NormalizedURL newMetadataLocation(TableMetadata tableMetadata, int version) {
    return requireReadableLocation(
        String.format(
            "%s/%05d-%s.metadata.json",
            metadataDirectory(tableMetadata), version, UUID.randomUUID()));
  }

  /** Builds and validates the next metadata location against the persisted table root. */
  public static NormalizedURL newMetadataLocation(
      TableMetadata tableMetadata, int version, NormalizedURL persistedTableLocation) {
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
    NormalizedURL metadataLocation = newMetadataLocation(tableMetadata, version);
    validateMetadataLocation(metadataLocation, persistedTableLocation);
    metadataLocation.validateCloudStoragePath();
    return metadataLocation;
  }

  /**
   * Validates the table root and optional write-metadata directory from an Iceberg metadata
   * document against the location stored in UC's table DAO.
   */
  public static void validateTableMetadataLocation(
      TableMetadata tableMetadata, NormalizedURL persistedTableLocation) {
    NormalizedURL metadataTableLocation = requireReadableLocation(tableMetadata.location());
    ValidationUtils.checkArgument(
        metadataTableLocation.equals(persistedTableLocation),
        "Iceberg table location ('%s') must match the persisted table location ('%s').",
        metadataTableLocation,
        persistedTableLocation);

    String configuredMetadataLocation =
        tableMetadata.properties().get(TableProperties.WRITE_METADATA_LOCATION);
    if (configuredMetadataLocation != null) {
      validateMetadataLocation(
          requireReadableLocation(configuredMetadataLocation), persistedTableLocation);
    }
  }

  /** Validates that a metadata file or metadata directory is strictly under the table root. */
  public static void validateMetadataLocation(
      NormalizedURL metadataLocation, NormalizedURL persistedTableLocation) {
    ValidationUtils.checkArgument(
        ExternalLocationUtils.isStrictSubpath(metadataLocation, persistedTableLocation),
        "Iceberg metadata location ('%s') must be a subpath of the persisted table location"
            + " ('%s').",
        metadataLocation,
        persistedTableLocation);
  }

  private static NormalizedURL requireReadableLocation(String path) {
    return readLocation(path)
        .orElseThrow(
            () -> new BaseException(ErrorCode.INVALID_ARGUMENT, "Unsupported path: " + path));
  }

  public static int parseMetadataVersion(NormalizedURL metadataLocation) {
    String location = metadataLocation.toString();
    String fileName = location.substring(location.lastIndexOf('/') + 1);
    Matcher matcher = METADATA_FILE_VERSION.matcher(fileName);
    if (matcher.matches()) {
      try {
        return Integer.parseInt(matcher.group(1));
      } catch (NumberFormatException e) {
        return -1;
      }
    }
    return -1;
  }

  public static String toIcebergMetadataLocation(NormalizedURL metadataLocation) {
    return UriScheme.fromURI(metadataLocation.toUri()) == UriScheme.FILE
        ? Paths.get(metadataLocation.toUri()).toString()
        : metadataLocation.toString();
  }

  private static void createStorageLocationDirIfAbsent(NormalizedURL location) {
    try {
      FileOperations.createStorageLocationDir(location);
    } catch (BaseException e) {
      if (e.getErrorCode() != ErrorCode.ALREADY_EXISTS) {
        throw e;
      }
    }
  }
}
