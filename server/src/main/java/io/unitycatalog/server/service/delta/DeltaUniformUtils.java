package io.unitycatalog.server.service.delta;

import io.unitycatalog.server.delta.model.DeltaUniformMetadata;
import io.unitycatalog.server.delta.model.DeltaUniformMetadataIceberg;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.DeltaCommit;
import io.unitycatalog.server.model.DeltaUniform;
import io.unitycatalog.server.model.DeltaUniformIceberg;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.net.URI;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Optional;

/**
 * Hub for UniForm-Iceberg cross-cutting logic. Shared between the create-time path ({@link
 * DeltaCreateTableMapper}, {@code TableRepository.createTableForDelta}) and the commit-time path
 * ({@code DeltaCommitRepository}). Centralized so the two cannot drift on what counts as a valid
 * UniForm state or on how UniForm fields are written to the DAO. Owns:
 *
 * <ul>
 *   <li>{@link #isIcebergEnabled} -- "is UniForm-Iceberg on?" predicate over a properties map.
 *   <li>{@link #validateConsistency} -- property/block presence consistency.
 *   <li>{@link #getUniformFields(DeltaUniformMetadata)} -- create-time wire-shape extract.
 *   <li>{@link #getUniformFields(DeltaCommit)} -- commit-time extract + shape + atomicity.
 *   <li>{@link #validateCreate} -- create-time atomicity + sequential + subpath check.
 *   <li>{@link #requireBasicShape} -- presence + size, shared by both extractors.
 *   <li>{@link #requireMetadataLocationSubpath} -- subpath rule, shared with the commit-time path.
 *   <li>{@link FieldNames} -- Delta REST (kebab-case) vs UC REST (snake_case) wire field spellings
 *       for shared validation messages.
 *   <li>{@link UniformIcebergFields} -- type-safe carrier for the validated fields
 *       (metadata-location, version, timestamp-ms, optional base-version) so no field is normalized
 *       or parsed twice.
 *   <li>{@link #requireBaseConvertedDeltaVersionMatches} -- commit-time sequential check.
 *   <li>{@link #applyToDao} -- writes the triple to the DAO; no-op when absent.
 *   <li>{@link #clearUnlessIcebergEnabled} -- clears the triple once UniForm-Iceberg is off.
 * </ul>
 */
public final class DeltaUniformUtils {
  private static final Instant MIN_CONVERTED_DELTA_TIMESTAMP =
      Instant.parse("1000-01-01T00:00:00Z");
  private static final Instant END_CONVERTED_DELTA_TIMESTAMP =
      Instant.parse("+10000-01-01T00:00:00Z");
  private static final long MIN_CONVERTED_DELTA_TIMESTAMP_MS =
      MIN_CONVERTED_DELTA_TIMESTAMP.toEpochMilli();
  private static final long END_CONVERTED_DELTA_TIMESTAMP_MS =
      END_CONVERTED_DELTA_TIMESTAMP.toEpochMilli();

  /**
   * Wire spelling of the UniForm Iceberg fields validated by both REST APIs ({@code
   * metadata-location}/{@code metadata_location}, {@code converted-delta-version}/{@code
   * converted_delta_version}, and {@code converted-delta-timestamp}/{@code
   * converted_delta_timestamp}). Delta REST-only rules (such as {@link #validateCreate}) use Delta
   * REST kebab-case directly.
   */
  public enum FieldNames {
    /** Kebab-case field names used by the Delta REST API ({@code api/delta.yaml}). */
    DELTA_REST(
        "uniform.iceberg.metadata-location",
        "uniform.iceberg.converted-delta-version",
        "uniform.iceberg.converted-delta-timestamp"),
    /** Snake-case field names used by the UC REST commit API ({@code api/all.yaml}). */
    UC_REST(
        "uniform.iceberg.metadata_location",
        "uniform.iceberg.converted_delta_version",
        "uniform.iceberg.converted_delta_timestamp");

    private final String metadataLocation;
    private final String convertedDeltaVersion;
    private final String convertedDeltaTimestamp;

    FieldNames(
        String metadataLocation, String convertedDeltaVersion, String convertedDeltaTimestamp) {
      this.metadataLocation = metadataLocation;
      this.convertedDeltaVersion = convertedDeltaVersion;
      this.convertedDeltaTimestamp = convertedDeltaTimestamp;
    }
  }

  private DeltaUniformUtils() {}

  /**
   * Maximum character length the server accepts for {@code uniform.iceberg.metadata-location}.
   * Matches the DAO column ({@code uniform_iceberg_metadata_location} length=65535) so a request
   * that passes here cannot fail later at persist time.
   */
  public static final int MAX_METADATA_LOCATION_CHARS = 65535;

  /**
   * UniForm Iceberg fields, normalized once at the request boundary. Callers normalize the
   * metadata-location (using {@link NormalizedURL#from(String)} or {@link NormalizedURL#from(URI)})
   * and convert the timestamp to epoch ms (parsing the ISO 8601 string once on the commit-side
   * path), then assemble this record. After {@link #requireBasicShape} succeeds the first three
   * fields are non-null and the location is within the size bound, so downstream code (subpath
   * check, DAO write) reads them without re-checking. {@code baseConvertedDeltaVersion} is the
   * wire-side optional (a sequential-validation hook for incremental conversion) carried through so
   * {@link #validateCreate} can reject it and {@link #requireBaseConvertedDeltaVersionMatches} can
   * check it without re-reading the wire object; modeled as {@link Optional} since the wire shape
   * itself marks it optional. Holding the values as a single carrier guarantees nothing is
   * normalized or parsed twice.
   */
  public record UniformIcebergFields(
      NormalizedURL metadataLocation,
      Long convertedDeltaVersion,
      Long convertedDeltaTimestampMs,
      Optional<Long> baseConvertedDeltaVersion) {}

  /** True when {@code properties} has {@code delta.enableIcebergCompatV2 = "true"}. */
  public static boolean isIcebergCompatV2Enabled(Map<String, String> properties) {
    return "true".equals(properties.get(DeltaConsts.TableProperties.ENABLE_ICEBERG_COMPAT_V2));
  }

  /**
   * True when the server flag and the table property together allow skipping the deletion-vectors
   * contract requirement: {@code server.managed-table.uniform-iceberg-v2.allow-missing-dv=true} AND
   * {@code delta.enableIcebergCompatV2=true}.
   */
  public static boolean shouldSkipDeletionVectorRequirement(
      Map<String, String> properties, ServerProperties serverProperties) {
    return serverProperties.isUniformIcebergV2AllowMissingDv()
        && isIcebergCompatV2Enabled(properties);
  }

  /**
   * True when {@code properties} declares the table as UniForm-Iceberg-enabled, i.e. property
   * {@link TableProperties#UNIVERSAL_FORMAT_ENABLED_FORMATS} contains {@link
   * DeltaConsts#UNIVERSAL_FORMAT_ICEBERG} as one of its comma-separated entries. Per Delta spec the
   * value is a list (today {@code iceberg} and {@code hudi}); a value like {@code "iceberg,hudi"}
   * still has Iceberg enabled, so a plain equality check would miss it. The single source of truth
   * for "is UniForm-Iceberg on?" -- callers must not re-derive this from the map directly so that
   * the property key/value strings live in one place.
   */
  public static boolean isIcebergEnabled(Map<String, String> properties) {
    if (properties == null) {
      return false;
    }
    String value = properties.get(TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS);
    if (value == null || value.isEmpty()) {
      return false;
    }
    for (String format : value.split(",")) {
      if (DeltaConsts.UNIVERSAL_FORMAT_ICEBERG.equals(format)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Validate that the {@code uniform} block is present iff {@code properties} declares the table as
   * UniForm-Iceberg-enabled (via {@code delta.universalFormat.enabledFormats=iceberg}). Either both
   * or neither must be set; any other combination would leave the table in a state the next commit
   * would reject.
   *
   * <p>{@code uniformPresent} is supplied as a boolean rather than the uniform object itself so
   * that the create path (delta.yaml's {@code DeltaUniformMetadata}) and the commit path
   * (all.yaml's {@code DeltaUniform}) can share this validator without coupling it to either wire
   * type.
   */
  public static void validateConsistency(Map<String, String> properties, boolean uniformPresent) {
    boolean enabledViaProperty = isIcebergEnabled(properties);
    if (enabledViaProperty && !uniformPresent) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Uniform metadata must be set when '"
              + TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS
              + "' includes '"
              + DeltaConsts.UNIVERSAL_FORMAT_ICEBERG
              + "'.");
    }
    if (!enabledViaProperty && uniformPresent) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Uniform metadata must not be set unless '"
              + TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS
              + "' includes '"
              + DeltaConsts.UNIVERSAL_FORMAT_ICEBERG
              + "'.");
    }
  }

  /**
   * Extract and shape-validate the create-time UniForm Iceberg fields from a request. Runs the
   * wire-shape checks that the commit path also runs:
   *
   * <ul>
   *   <li>{@code uniform.iceberg} is not null;
   *   <li>basic shape (presence + size) via {@link #requireBasicShape};
   *   <li>{@code converted-delta-timestamp} is in epoch milliseconds from year 1000 to 9999.
   * </ul>
   *
   * <p>Create-time-specific rules ({@code converted-delta-version} must be 0 or 1, {@code
   * base-converted-delta-version} must be unset, subpath) live in {@link #validateCreate}, where
   * the table location is also available. Returns {@code Optional.empty()} when no UniForm metadata
   * was supplied; otherwise returns a record whose metadata-location has been normalized exactly
   * once and is reused downstream by {@link #applyToDao}.
   */
  public static Optional<UniformIcebergFields> getUniformFields(DeltaUniformMetadata uniform) {
    if (uniform == null) {
      return Optional.empty();
    }
    DeltaUniformMetadataIceberg iceberg =
        ValidationUtils.checkNotNull(
            uniform.getIceberg(), "uniform.iceberg is required when uniform is set.");
    UniformIcebergFields fields =
        new UniformIcebergFields(
            NormalizedURL.from(iceberg.getMetadataLocation()),
            iceberg.getConvertedDeltaVersion(),
            iceberg.getConvertedDeltaTimestamp(),
            Optional.ofNullable(iceberg.getBaseConvertedDeltaVersion()));
    requireBasicShape(fields, FieldNames.DELTA_REST);
    requireConvertedDeltaTimestampInRange(fields.convertedDeltaTimestampMs());
    return Optional.of(fields);
  }

  /**
   * Extract and shape-validate the commit-time UniForm Iceberg fields. Co-located with the
   * create-time overload so the two paths can't drift on which fields are required, how the
   * location is normalized, or how the timestamp is parsed. Runs the validations that don't need
   * the table's stored URL:
   *
   * <ul>
   *   <li>{@code uniform.iceberg} is not null;
   *   <li>a non-null {@code converted_delta_timestamp} parses as an ISO 8601 instant from year 1000
   *       to 9999;
   *   <li>basic shape (presence + size) via {@link #requireBasicShape};
   *   <li>commit-version atomicity: {@code converted_delta_version} must equal {@code
   *       commit.commitInfo.version} when commit-info is present.
   * </ul>
   *
   * <p>The metadata-location is normalized exactly once and the ISO 8601 timestamp parsed exactly
   * once; both are returned in {@link UniformIcebergFields} so the subpath check ({@code
   * DeltaCommitRepository.validateTableForCommit}) and the DAO write ({@link #applyToDao}) reuse
   * them without re-doing the work. Returns {@code Optional.empty()} when no UniForm metadata was
   * supplied.
   */
  public static Optional<UniformIcebergFields> getUniformFields(DeltaCommit commit) {
    DeltaUniform uniform = commit.getUniform();
    if (uniform == null) {
      return Optional.empty();
    }
    DeltaUniformIceberg iceberg =
        ValidationUtils.checkNotNull(
            uniform.getIceberg(), "Field cannot be null in uniform: iceberg");
    String timestampStr = iceberg.getConvertedDeltaTimestamp();
    UniformIcebergFields fields =
        new UniformIcebergFields(
            NormalizedURL.from(iceberg.getMetadataLocation()),
            iceberg.getConvertedDeltaVersion(),
            timestampStr == null ? null : parseConvertedDeltaTimestampMs(timestampStr),
            Optional.ofNullable(iceberg.getBaseConvertedDeltaVersion()));
    requireBasicShape(fields, FieldNames.UC_REST);
    if (commit.getCommitInfo() != null) {
      requireConvertedDeltaVersionEquals(
          fields, commit.getCommitInfo().getVersion(), FieldNames.UC_REST);
    }
    return Optional.of(fields);
  }

  /**
   * Parse the commit-time {@code converted_delta_timestamp} into epoch milliseconds.
   *
   * <p>The range is the one every supported database can store: MySQL {@code DATETIME} holds years
   * 1000 to 9999.
   *
   * @param timestamp the wire value, an ISO 8601 UTC instant such as {@code
   *     2025-01-04T03:13:11.423Z}
   * @return the instant as epoch milliseconds
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} when the value does not parse as
   *     an instant or is outside years 1000 to 9999
   */
  private static long parseConvertedDeltaTimestampMs(String timestamp) {
    Instant instant;
    try {
      instant = Instant.parse(timestamp);
    } catch (DateTimeParseException e) {
      throw invalidConvertedDeltaTimestamp(timestamp, e);
    }
    if (instant.isBefore(MIN_CONVERTED_DELTA_TIMESTAMP)
        || !instant.isBefore(END_CONVERTED_DELTA_TIMESTAMP)) {
      throw invalidConvertedDeltaTimestamp(timestamp, null);
    }
    return instant.toEpochMilli();
  }

  private static BaseException invalidConvertedDeltaTimestamp(String timestamp, Throwable cause) {
    return new BaseException(
        ErrorCode.INVALID_ARGUMENT,
        FieldNames.UC_REST.convertedDeltaTimestamp
            + " must be an ISO 8601 UTC instant from year 1000 to 9999, such as"
            + " 2025-01-04T03:13:11.423Z, but was '"
            + timestamp
            + "'.",
        cause);
  }

  /**
   * Enforce the year 1000 to 9999 bound on the Delta REST epoch-millisecond timestamp so every
   * supported database can store it (MySQL {@code DATETIME} holds years 1000 to 9999).
   */
  private static void requireConvertedDeltaTimestampInRange(long timestampMs) {
    if (timestampMs < MIN_CONVERTED_DELTA_TIMESTAMP_MS
        || timestampMs >= END_CONVERTED_DELTA_TIMESTAMP_MS) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          FieldNames.DELTA_REST.convertedDeltaTimestamp
              + " must be epoch milliseconds from year 1000 to 9999 ("
              + MIN_CONVERTED_DELTA_TIMESTAMP_MS
              + " to "
              + (END_CONVERTED_DELTA_TIMESTAMP_MS - 1)
              + "), but was "
              + timestampMs
              + ".");
    }
  }

  /**
   * Pin the UniForm converted delta version equal to {@code commitVersion} -- the commit-time
   * atomicity rule, shared by the UC REST commit path and the Delta {@code add-commit} path.
   */
  public static void requireConvertedDeltaVersionEquals(
      UniformIcebergFields fields, long commitVersion, FieldNames fieldNames) {
    ValidationUtils.checkArgument(
        fields.convertedDeltaVersion().equals(commitVersion),
        "%s (%d) must equal commit version (%d)",
        fieldNames.convertedDeltaVersion,
        fields.convertedDeltaVersion(),
        commitVersion);
  }

  /**
   * Run the Delta REST create-time validations that {@link #getUniformFields(DeltaUniformMetadata)}
   * cannot (Delta REST only; all error messages use Delta REST kebab-case field names):
   *
   * <ul>
   *   <li>create-time atomicity: {@code converted-delta-version} is {@code 0} or {@code 1} (V2 or
   *       V3-catalog-managed);
   *   <li>create-time sequential: {@code base-converted-delta-version} must be unset, since there
   *       is no prior stored {@code converted-delta-version} for an incremental conversion to
   *       reference;
   *   <li>create-time subpath: the {@code metadata-location} must be inside the table's storage
   *       root (mirrors the commit-time {@code DeltaCommitRepository.validateTableForCommit}).
   * </ul>
   *
   * <p>No-op when {@code uniformFields} is empty. Property/block consistency is the caller's
   * responsibility (see {@link #validateConsistency}); wire-shape is {@link
   * #getUniformFields(DeltaUniformMetadata)}'s.
   */
  public static void validateCreate(
      Optional<UniformIcebergFields> uniformFields, NormalizedURL tableLocation) {
    if (uniformFields.isEmpty()) {
      return;
    }
    UniformIcebergFields fields = uniformFields.get();
    long version = fields.convertedDeltaVersion();
    ValidationUtils.checkArgument(
        version == 0L || version == 1L,
        "uniform.iceberg.converted-delta-version must be 0 or 1 at create time, got %d.",
        version);
    ValidationUtils.checkArgument(
        fields.baseConvertedDeltaVersion().isEmpty(),
        "uniform.iceberg.base-converted-delta-version must not be set at create time:"
            + " the table has no prior converted-delta-version for it to reference.");
    requireMetadataLocationSubpath(fields.metadataLocation(), tableLocation, FieldNames.DELTA_REST);
  }

  /**
   * Validate the basic shape of an Iceberg block (presence + size). Callers extract their wire
   * shape into a {@link UniformIcebergFields} -- normalizing the metadata-location and parsing the
   * timestamp to epoch ms -- and pass the assembled record here together with {@code fieldNames}
   * for the endpoint's wire spelling. After this method returns, every field is non-null and the
   * location is within the size bound, so downstream code (subpath check, DAO write) can read the
   * record without re-checking. Shared between {@link #getUniformFields(DeltaUniformMetadata)}
   * (Delta REST) and {@link #getUniformFields(DeltaCommit)} (UC REST).
   */
  private static void requireBasicShape(UniformIcebergFields fields, FieldNames fieldNames) {
    ValidationUtils.checkArgument(
        fields.metadataLocation() != null,
        "%s is required when uniform is set.",
        fieldNames.metadataLocation);
    ValidationUtils.checkArgument(
        fields.convertedDeltaVersion() != null,
        "%s is required when uniform is set.",
        fieldNames.convertedDeltaVersion);
    ValidationUtils.checkArgument(
        fields.convertedDeltaTimestampMs() != null,
        "%s is required when uniform is set.",
        fieldNames.convertedDeltaTimestamp);
    int locationChars = fields.metadataLocation().toString().length();
    ValidationUtils.checkArgument(
        locationChars <= MAX_METADATA_LOCATION_CHARS,
        "%s length (%d) exceeds the maximum allowed (%d).",
        fieldNames.metadataLocation,
        locationChars,
        MAX_METADATA_LOCATION_CHARS);
  }

  /**
   * Throw {@code INVALID_ARGUMENT} unless {@code metadataLocation} is strictly inside {@code
   * tableLocation}. Both inputs are typed {@link NormalizedURL} so callers normalize once at the
   * boundary rather than this helper re-normalizing on every call. The UC Delta API spec requires
   * the Iceberg sidecar metadata to live under the table's storage root so table-level credential
   * vending and lifecycle (delete/rename) cover it -- a path outside the root would be orphaned
   * when the table is dropped. Shared between create-time ({@link #validateCreate}) and commit-time
   * ({@code DeltaCommitRepository.validateTableForCommit} and {@code
   * DeltaCommitRepository.applyCommitAndBackfillInSession}) call sites.
   */
  public static void requireMetadataLocationSubpath(
      NormalizedURL metadataLocation, NormalizedURL tableLocation, FieldNames fieldNames) {
    ValidationUtils.checkArgument(
        metadataLocation.toString().startsWith(tableLocation.toString() + "/"),
        "%s ('%s') must be a subpath of the table location ('%s').",
        fieldNames.metadataLocation,
        metadataLocation,
        tableLocation);
  }

  /**
   * Commit-time sequential check: a supplied {@code base-converted-delta-version} must equal the
   * table's stored converted Delta version, so a converter that worked from stale Iceberg metadata
   * cannot replace a newer metadata location. No-op when the version is not supplied.
   *
   * @throws BaseException with {@link ErrorCode#UPDATE_REQUIREMENT_CONFLICT} on mismatch, including
   *     when the table has no stored converted Delta version
   */
  public static void requireBaseConvertedDeltaVersionMatches(
      TableInfoDAO dao, Optional<UniformIcebergFields> fields) {
    Optional<Long> base = fields.flatMap(UniformIcebergFields::baseConvertedDeltaVersion);
    Long stored = dao.getUniformIcebergConvertedDeltaVersion();
    if (base.isPresent() && !base.get().equals(stored)) {
      throw new BaseException(
          ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
          String.format(
              "UniForm base converted Delta version %d does not match the table's converted Delta"
                  + " version %s. Reload the table and convert from its current Iceberg metadata.",
              base.get(), stored == null ? "(none)" : stored));
    }
  }

  /**
   * Apply pre-validated, pre-normalized UniForm Iceberg fields onto a {@link TableInfoDAO}. No-op
   * when {@code fields} is empty (no UniForm metadata supplied for this request). All
   * presence/shape validation must already have been done by the caller via {@link #validateCreate}
   * or commit-time validation; this method only writes.
   */
  public static void applyToDao(TableInfoDAO dao, Optional<UniformIcebergFields> fields) {
    fields.ifPresent(
        f ->
            dao.updateUniformIcebergMetadata(
                f.metadataLocation(), f.convertedDeltaVersion(), f.convertedDeltaTimestampMs()));
  }

  /**
   * Clear the UniForm Iceberg fields on a Delta table's {@link TableInfoDAO} unless {@code
   * properties}, the table's properties after the request, enable UniForm-Iceberg. Otherwise a
   * table that turned UniForm off keeps being served at its last converted version through the
   * Iceberg REST catalog and in the {@code uniform} block of the Delta {@code loadTable}. Callers
   * must only pass Delta tables: a native Iceberg table keeps its metadata pointer in the same
   * column.
   */
  public static void clearUnlessIcebergEnabled(TableInfoDAO dao, Map<String, String> properties) {
    if (!isIcebergEnabled(properties)) {
      dao.clearUniformIcebergMetadata();
    }
  }
}
