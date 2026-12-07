package io.unitycatalog.server.service.iceberg;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import io.unitycatalog.server.utils.ValidationUtils;
import java.net.URI;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadata.MetadataLogEntry;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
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

  /** Writes metadata only within the table location persisted by UC. */
  public void writeTableMetadata(
      TableMetadata tableMetadata,
      NormalizedURL metadataLocation,
      NormalizedURL persistedTableLocation) {
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
    validateMetadataLocation(metadataLocation, persistedTableLocation);
    try (FileIO fileIO =
        fileOperations.getFileIO(persistedTableLocation, CredentialContext.READ_WRITE)) {
      TableMetadataParser.write(tableMetadata, fileIO.newOutputFile(metadataLocation.toString()));
    }
  }

  /**
   * For local file locations, pre-creates the table's directory layout so staged creates can write
   * data and manifest files before the first metadata commit. Object stores have no directories.
   * Prepares the directories only after validating the table's client-supplied locations.
   */
  public void prepareTableLocation(
      TableMetadata tableMetadata, NormalizedURL persistedTableLocation) {
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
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
   * spelling up to any query or fragment, where Iceberg's S3 location parsing ends the key.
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
    return spelling.split("\\?", -1)[0].split("#", -1)[0];
  }

  /** Builds the location of the next metadata file, following Iceberg's naming scheme. */
  private static NormalizedURL newMetadataLocation(TableMetadata tableMetadata, int version) {
    String metadataDirectory =
        tableMetadata
            .properties()
            .getOrDefault(
                TableProperties.WRITE_METADATA_LOCATION, tableMetadata.location() + "/metadata");
    return NormalizedURL.from(
        String.format("%s/%05d-%s.metadata.json", metadataDirectory, version, UUID.randomUUID()));
  }

  /** Builds and validates the next metadata location against the persisted table root. */
  public static NormalizedURL newMetadataLocation(
      TableMetadata tableMetadata, int version, NormalizedURL persistedTableLocation) {
    validateTableMetadataLocation(tableMetadata, persistedTableLocation);
    NormalizedURL metadataLocation = newMetadataLocation(tableMetadata, version);
    validateMetadataLocation(metadataLocation, persistedTableLocation);
    return metadataLocation;
  }

  /**
   * Validates the table root and optional write-metadata directory from an Iceberg metadata
   * document against the location stored in UC's table DAO.
   */
  public static void validateTableMetadataLocation(
      TableMetadata tableMetadata, NormalizedURL persistedTableLocation) {
    NormalizedURL metadataTableLocation = NormalizedURL.from(tableMetadata.location());
    ValidationUtils.checkArgument(
        metadataTableLocation.equals(persistedTableLocation),
        "Iceberg table location ('%s') must match the persisted table location ('%s').",
        metadataTableLocation,
        persistedTableLocation);

    String configuredMetadataLocation =
        tableMetadata.properties().get(TableProperties.WRITE_METADATA_LOCATION);
    if (configuredMetadataLocation != null) {
      validateMetadataLocation(
          NormalizedURL.from(configuredMetadataLocation), persistedTableLocation);
    }
  }

  /** Validates that a metadata file or metadata directory is strictly under the table root. */
  public static void validateMetadataLocation(
      NormalizedURL metadataLocation, NormalizedURL persistedTableLocation) {
    ValidationUtils.checkArgument(
        metadataLocation.toString().startsWith(persistedTableLocation.toString() + "/"),
        "Iceberg metadata location ('%s') must be a subpath of the persisted table location"
            + " ('%s').",
        metadataLocation,
        persistedTableLocation);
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
