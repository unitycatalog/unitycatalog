package io.unitycatalog.server.service.delta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.delta.model.DeltaUniformMetadata;
import io.unitycatalog.server.delta.model.DeltaUniformMetadataIceberg;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.DeltaCommit;
import io.unitycatalog.server.model.DeltaCommitInfo;
import io.unitycatalog.server.model.DeltaUniform;
import io.unitycatalog.server.model.DeltaUniformIceberg;
import io.unitycatalog.server.service.delta.DeltaUniformUtils.FieldNames;
import io.unitycatalog.server.utils.NormalizedURL;
import java.net.URI;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class DeltaUniformUtilsTest {
  private static final String TABLE_LOCATION = "s3://bucket/table";
  private static final String METADATA_LOCATION = TABLE_LOCATION + "/metadata/v1.metadata.json";

  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "2025-01-04T03:13:11.423Z, 1735960391423",
    "2025-01-04T03:13:11.423+00:00, 1735960391423",
    "2025-01-04T03:13:11+05:30, 1735940591000",
    "1000-01-01T00:00:00Z, -30610224000000",
    "9999-12-31T23:59:59.999Z, 253402300799999"
  })
  public void commitTimestampParsesToEpochMillis(String timestamp, long expectedMs) {
    assertThat(
            DeltaUniformUtils.getUniformFields(commitWithTimestamp(timestamp))
                .orElseThrow()
                .convertedDeltaTimestampMs())
        .isEqualTo(expectedMs);
  }

  @ParameterizedTest(name = "''{0}''")
  @ValueSource(
      strings = {
        "2025-01-04T03:13:11.423",
        "not-a-date",
        "",
        " 2025-01-04T03:13:11.423Z",
        "0999-12-31T23:59:59.999Z",
        "+10000-01-01T00:00:00Z",
        "+292278994-08-17T07:12:55.808Z",
        "-292275055-05-16T16:47:04.191Z"
      })
  public void malformedCommitTimestampIsInvalidArgument(String timestamp) {
    assertThatThrownBy(() -> DeltaUniformUtils.getUniformFields(commitWithTimestamp(timestamp)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessage(
            "uniform.iceberg.converted_delta_timestamp must be an ISO 8601 UTC instant from year"
                + " 1000 to 9999, such as 2025-01-04T03:13:11.423Z, but was '"
                + timestamp
                + "'.");
  }

  @Test
  public void missingCommitTimestampIsRequired() {
    assertInvalidArgument(
        () -> DeltaUniformUtils.getUniformFields(commitWithTimestamp(null)),
        "uniform.iceberg.converted_delta_timestamp is required when uniform is set.");
  }

  @Test
  public void ucRestMessagesUseSnakeCaseFieldNames() {
    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaCommit()
                    .uniform(
                        new DeltaUniform()
                            .iceberg(
                                new DeltaUniformIceberg()
                                    .convertedDeltaVersion(1L)
                                    .convertedDeltaTimestamp("2025-01-04T03:13:11.423Z")))),
        "uniform.iceberg.metadata_location is required when uniform is set.");

    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaCommit()
                    .uniform(
                        new DeltaUniform()
                            .iceberg(
                                new DeltaUniformIceberg()
                                    .metadataLocation(URI.create(METADATA_LOCATION))
                                    .convertedDeltaTimestamp("2025-01-04T03:13:11.423Z")))),
        "uniform.iceberg.converted_delta_version is required when uniform is set.");

    String oversizedLocation =
        TABLE_LOCATION + "/" + "x".repeat(DeltaUniformUtils.MAX_METADATA_LOCATION_CHARS);
    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaCommit()
                    .uniform(
                        new DeltaUniform()
                            .iceberg(
                                new DeltaUniformIceberg()
                                    .metadataLocation(URI.create(oversizedLocation))
                                    .convertedDeltaVersion(1L)
                                    .convertedDeltaTimestamp("2025-01-04T03:13:11.423Z")))),
        "uniform.iceberg.metadata_location length ("
            + oversizedLocation.length()
            + ") exceeds the maximum allowed ("
            + DeltaUniformUtils.MAX_METADATA_LOCATION_CHARS
            + ").");

    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaCommit()
                    .commitInfo(new DeltaCommitInfo().version(1L))
                    .uniform(
                        new DeltaUniform()
                            .iceberg(
                                new DeltaUniformIceberg()
                                    .metadataLocation(URI.create(METADATA_LOCATION))
                                    .convertedDeltaVersion(2L)
                                    .convertedDeltaTimestamp("2025-01-04T03:13:11.423Z")))),
        "uniform.iceberg.converted_delta_version (2) must equal commit version (1)");

    assertInvalidArgument(
        () ->
            DeltaUniformUtils.requireMetadataLocationSubpath(
                NormalizedURL.from("s3://elsewhere/v1.metadata.json"),
                NormalizedURL.from(TABLE_LOCATION),
                FieldNames.UC_REST),
        "uniform.iceberg.metadata_location ('s3://elsewhere/v1.metadata.json') must be a subpath"
            + " of the table location ('"
            + TABLE_LOCATION
            + "').");
  }

  @Test
  public void deltaRestMessagesUseKebabCaseFieldNames() {
    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaUniformMetadata()
                    .iceberg(
                        new DeltaUniformMetadataIceberg()
                            .convertedDeltaVersion(1L)
                            .convertedDeltaTimestamp(1735960391423L))),
        "uniform.iceberg.metadata-location is required when uniform is set.");

    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaUniformMetadata()
                    .iceberg(
                        new DeltaUniformMetadataIceberg()
                            .metadataLocation(METADATA_LOCATION)
                            .convertedDeltaTimestamp(1735960391423L))),
        "uniform.iceberg.converted-delta-version is required when uniform is set.");

    assertInvalidArgument(
        () -> DeltaUniformUtils.getUniformFields(deltaUniformWithTimestamp(null)),
        "uniform.iceberg.converted-delta-timestamp is required when uniform is set.");

    String oversizedLocation =
        TABLE_LOCATION + "/" + "x".repeat(DeltaUniformUtils.MAX_METADATA_LOCATION_CHARS);
    assertInvalidArgument(
        () ->
            DeltaUniformUtils.getUniformFields(
                new DeltaUniformMetadata()
                    .iceberg(
                        new DeltaUniformMetadataIceberg()
                            .metadataLocation(oversizedLocation)
                            .convertedDeltaVersion(1L)
                            .convertedDeltaTimestamp(1735960391423L))),
        "uniform.iceberg.metadata-location length ("
            + oversizedLocation.length()
            + ") exceeds the maximum allowed ("
            + DeltaUniformUtils.MAX_METADATA_LOCATION_CHARS
            + ").");

    DeltaUniformUtils.UniformIcebergFields fields =
        DeltaUniformUtils.getUniformFields(deltaUniformWithTimestamp(1735960391423L)).orElseThrow();
    assertInvalidArgument(
        () ->
            DeltaUniformUtils.requireConvertedDeltaVersionEquals(fields, 2L, FieldNames.DELTA_REST),
        "uniform.iceberg.converted-delta-version (1) must equal commit version (2)");

    assertInvalidArgument(
        () ->
            DeltaUniformUtils.requireMetadataLocationSubpath(
                NormalizedURL.from("s3://elsewhere/v1.metadata.json"),
                NormalizedURL.from(TABLE_LOCATION),
                FieldNames.DELTA_REST),
        "uniform.iceberg.metadata-location ('s3://elsewhere/v1.metadata.json') must be a subpath"
            + " of the table location ('"
            + TABLE_LOCATION
            + "').");
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(longs = {-30610224000000L, 0L, 1735960391423L, 253402300799999L})
  public void deltaRestTimestampInRangeIsAccepted(long timestampMs) {
    assertThat(
            DeltaUniformUtils.getUniformFields(deltaUniformWithTimestamp(timestampMs))
                .orElseThrow()
                .convertedDeltaTimestampMs())
        .isEqualTo(timestampMs);
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(longs = {Long.MIN_VALUE, -30610224000001L, 253402300800000L, Long.MAX_VALUE})
  public void deltaRestTimestampOutOfRangeIsInvalidArgument(long timestampMs) {
    assertInvalidArgument(
        () -> DeltaUniformUtils.getUniformFields(deltaUniformWithTimestamp(timestampMs)),
        "uniform.iceberg.converted-delta-timestamp must be epoch milliseconds from year 1000 to"
            + " 9999 (-30610224000000 to 253402300799999), but was "
            + timestampMs
            + ".");
  }

  private static void assertInvalidArgument(ThrowingCallable action, String expectedMessage) {
    assertThatThrownBy(action)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessage(expectedMessage);
  }

  private static DeltaCommit commitWithTimestamp(String timestamp) {
    return new DeltaCommit()
        .uniform(
            new DeltaUniform()
                .iceberg(
                    new DeltaUniformIceberg()
                        .metadataLocation(URI.create(METADATA_LOCATION))
                        .convertedDeltaVersion(1L)
                        .convertedDeltaTimestamp(timestamp)));
  }

  private static DeltaUniformMetadata deltaUniformWithTimestamp(Long timestampMs) {
    return new DeltaUniformMetadata()
        .iceberg(
            new DeltaUniformMetadataIceberg()
                .metadataLocation(METADATA_LOCATION)
                .convertedDeltaVersion(1L)
                .convertedDeltaTimestamp(timestampMs));
  }
}
