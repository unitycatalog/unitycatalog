package io.unitycatalog.server.sdk.volume;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CreateVolumeRequestContent;
import io.unitycatalog.client.model.UpdateVolumeRequestContent;
import io.unitycatalog.client.model.VolumeInfo;
import io.unitycatalog.client.model.VolumeType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.volume.BaseVolumeCRUDTest;
import io.unitycatalog.server.base.volume.VolumeOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class SdkVolumeCRUDTest extends BaseVolumeCRUDTest {

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected VolumeOperations createVolumeOperations(ServerConfig config) {
    return new SdkVolumeOperations(TestUtils.createApiClient(config));
  }

  @Test
  public void testCreateExternalVolumePreservesPercentKeys() throws ApiException {
    for (String scheme : List.of("s3", "gs")) {
      String location = scheme + "://bucket/sales%20data/value=%2F%25";
      var created =
          volumeOperations.createVolume(
              new CreateVolumeRequestContent()
                  .name("percent_key_" + scheme)
                  .catalogName(TestUtils.CATALOG_NAME)
                  .schemaName(TestUtils.SCHEMA_NAME)
                  .volumeType(VolumeType.EXTERNAL)
                  .storageLocation(location));
      assertThat(volumeOperations.getVolume(created.getFullName()).getStorageLocation())
          .isEqualTo(location);
    }
  }

  @Test
  public void testGetAndDeleteVolumeThatDoesNotExist() throws ApiException {
    String missingVolume = TestUtils.SCHEMA_FULL_NAME + ".no_such_volume";

    // Both paths read the volume through VolumeRepository.getVolume, which looked up the DAO and
    // used it without checking that the lookup found anything, so a missing volume surfaced as a
    // 500 that named an internal class rather than as a not-found.
    TestUtils.assertApiException(
        () -> volumeOperations.getVolume(missingVolume),
        ErrorCode.NOT_FOUND,
        "Volume not found: " + missingVolume);
    TestUtils.assertApiException(
        () -> volumeOperations.deleteVolume(missingVolume),
        ErrorCode.NOT_FOUND,
        "Volume not found: " + missingVolume);
  }

  @Test
  public void testCreateVolumeRejectsInvalidRequests() throws ApiException {
    // An external volume cannot be the root of a bucket.
    CreateVolumeRequestContent rootLocation =
        new CreateVolumeRequestContent()
            .name("root_location_volume")
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation("s3://bucket/");

    assertThatExceptionOfType(ApiException.class)
        .isThrownBy(() -> volumeOperations.createVolume(rootLocation))
        .satisfies(
            exception ->
                assertThat(exception.getCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT.getHttpStatus().code()))
        .withMessageContaining("must include a non-empty path prefix")
        .withMessageContaining("s3://bucket/");

    // A create without a volume_type is refused and creates no volume.
    CreateVolumeRequestContent noVolumeType =
        new CreateVolumeRequestContent()
            .name("no_type_volume")
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .storageLocation("s3://bucket/no_type_volume");
    String fullName = TestUtils.SCHEMA_FULL_NAME + ".no_type_volume";

    TestUtils.assertApiException(
        () -> volumeOperations.createVolume(noVolumeType),
        ErrorCode.INVALID_ARGUMENT,
        "volume_type is required.");
    TestUtils.assertApiException(
        () -> volumeOperations.getVolume(fullName),
        ErrorCode.NOT_FOUND,
        "Volume not found: " + fullName);
  }

  private static CreateVolumeRequestContent externalVolume(String name, String schemaName) {
    return new CreateVolumeRequestContent()
        .name(name)
        .catalogName(TestUtils.CATALOG_NAME)
        .schemaName(schemaName)
        .volumeType(VolumeType.EXTERNAL)
        .storageLocation("s3://bucket/" + name.toLowerCase());
  }

  @Test
  public void testMixedCaseNamesAreLowercased() throws ApiException {
    String catalog = TestUtils.CATALOG_NAME.toUpperCase();
    String schema = TestUtils.SCHEMA_NAME.toUpperCase();
    assertThat(
            volumeOperations
                .createVolume(externalVolume("Raw", schema).catalogName(catalog))
                .getFullName())
        .isEqualTo(TestUtils.SCHEMA_FULL_NAME + ".raw");
    assertThat(volumeOperations.getVolume(TestUtils.SCHEMA_FULL_NAME.toUpperCase() + ".RAW"))
        .extracting(VolumeInfo::getName)
        .isEqualTo("raw");
    assertThat(volumeOperations.listVolumes(catalog, schema, Optional.empty()))
        .extracting(VolumeInfo::getName)
        .containsExactly("raw");
    assertThat(
            volumeOperations.updateVolume(
                TestUtils.SCHEMA_FULL_NAME.toUpperCase() + ".Raw",
                new UpdateVolumeRequestContent().newName("Curated")))
        .extracting(VolumeInfo::getName)
        .isEqualTo("curated");
    volumeOperations.deleteVolume(TestUtils.SCHEMA_FULL_NAME + ".CURATED");
    assertThat(volumeOperations.listVolumes(catalog, schema, Optional.empty())).isEmpty();
  }

  @Test
  public void testLosingARaceToTheSameNameIsAlreadyExists() throws Exception {
    VolumeInfo first =
        volumeOperations.createVolume(externalVolume("first", TestUtils.SCHEMA_NAME));
    volumeOperations.createVolume(externalVolume("second", TestUtils.SCHEMA_NAME));
    assertLosesNameRace(
        VolumeInfoDAO.class,
        session ->
            session.persist(
                VolumeInfoDAO.builder()
                    .id(UUID.randomUUID())
                    .name("raced")
                    .schemaId(UUID.fromString(schemaId))
                    .build()),
        () -> volumeOperations.createVolume(externalVolume("raced", TestUtils.SCHEMA_NAME)),
        ErrorCode.RESOURCE_ALREADY_EXISTS);
    assertLosesNameRace(
        VolumeInfoDAO.class,
        session ->
            TestDatabase.setColumn(
                session,
                VolumeInfoDAO.class,
                UUID.fromString(first.getVolumeId()),
                "name",
                "renamed"),
        () ->
            volumeOperations.updateVolume(
                TestUtils.SCHEMA_FULL_NAME + ".second",
                new UpdateVolumeRequestContent().newName("renamed")),
        ErrorCode.RESOURCE_ALREADY_EXISTS);
  }
}
