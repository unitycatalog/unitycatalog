package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.server.audit.AuditRecord;
import io.unitycatalog.server.audit.CapturingAuditSink;
import io.unitycatalog.server.base.BaseCRUDTestWithMockCredentials;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.LocalMappingFileOperations;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Credential-vending integration for the Iceberg REST catalog, driven through the hand-rolled
 * {@link IcebergRestClient}. Extends {@link BaseCRUDTestWithMockCredentials} so the server runs
 * with mock cloud-credential vendors, and decorates {@link FileOperations} with {@link
 * LocalMappingFileOperations} so a cloud-rooted catalog's file IO runs on the local filesystem
 * while still requiring the credentials UC vends. {@code IcebergRestCatalogTest} covers the REST
 * surface; this focuses on the vended-credential path, which needs the mock-credential harness.
 */
public class IcebergRestCatalogCredentialVendingTest extends BaseCRUDTestWithMockCredentials {

  private static final String CLOUD_CATALOG = "uc_iceberg_cloud";

  private IcebergRestClient icebergClient;
  // Maps a registered cloud prefix to a local dir; kept so a test can register its catalog root and
  // resolve cloud locations back to local paths.
  private LocalMappingFileOperations mappingFileOperations;
  private final Map<String, String> expectedCredentials =
      new HashMap<>(EXPECTED_VENDED_S3_CREDENTIALS);

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig serverConfig) {
    return new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.AUDIT_SINK.getKey(), CapturingAuditSink.class.getName());
    CapturingAuditSink.reset();
  }

  @Override
  protected FileOperations decorateFileOperations(FileOperations fileOperations) {
    // Map a registered cloud prefix to local files so the cloud file-IO path can run without a real
    // backend, validating UC vended the expected credentials before any access. The root is
    // registered after the server starts, so keep the instance.
    mappingFileOperations = new LocalMappingFileOperations(fileOperations, expectedCredentials);
    return mappingFileOperations;
  }

  @BeforeEach
  @Override
  public void setUp() {
    // Creates the default (file://) catalog + schema and the mock cloud-credential vendors.
    super.setUp();
    icebergClient = new IcebergRestClient(serverConfig);
  }

  /**
   * Registers a cloud-storage mapping and creates a catalog rooted there with the {@code
   * SCHEMA_NAME} namespace.
   */
  @SneakyThrows
  private void createCloudCatalog(String catalog, String cloudRoot, Path localDir) {
    mappingFileOperations.mapLocation(NormalizedURL.from(cloudRoot), localDir);
    catalogOperations.createCatalog(new CreateCatalog().name(catalog).storageRoot(cloudRoot));
    icebergClient.createNamespace(catalog, TestUtils.SCHEMA_NAME);
  }

  private Path localPathOf(String cloudLocation) {
    return mappingFileOperations.localPathOf(NormalizedURL.from(cloudLocation));
  }

  /**
   * The cloud schemes to vend for, each with the config key and expected value UC returns for it:
   * s3 vends static credentials through the real {@code AwsCredentialVendor} (access key pinned to
   * {@code S3_ACCESS_KEY}); gs vends an OAuth token through the mock GCS vendor; abfs vends a
   * user-delegation SAS token through the mock Azure vendor (pinned to {@code test-sas-token},
   * keyed by storage account like {@link
   * BaseCRUDTestWithMockCredentials#assertTemporaryCredentials}).
   */
  private static Stream<Arguments> cloudCredentialCases() {
    return Stream.of(
        Arguments.of("s3", S3FileIOProperties.ACCESS_KEY_ID, S3_ACCESS_KEY),
        Arguments.of("gs", GCPProperties.GCS_OAUTH2_TOKEN, GCS_OAUTH_TOKEN),
        Arguments.of(
            "abfs",
            AzureProperties.ADLS_SAS_TOKEN_PREFIX + CONFIGURED_BUCKET + ".dfs.core.windows.net",
            "test-sas-token"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3", "gs"})
  public void registersCloudTableWithResponseCredentials(String scheme) throws Exception {
    String credentialKey =
        scheme.equals("s3") ? S3FileIOProperties.ACCESS_KEY_ID : GCPProperties.GCS_OAUTH2_TOKEN;
    String credentialValue =
        scheme.equals("s3") ? EchoAwsStsClient.RETURN_ACCESS_KEY : GCS_OAUTH_TOKEN;
    if (scheme.equals("s3")) {
      expectedCredentials.put(S3FileIOProperties.ACCESS_KEY_ID, EchoAwsStsClient.RETURN_ACCESS_KEY);
      expectedCredentials.put(
          S3FileIOProperties.SECRET_ACCESS_KEY, EchoAwsStsClient.RETURN_SECRET_KEY);
      expectedCredentials.remove(S3FileIOProperties.SESSION_TOKEN);
    }
    String root = scheme + "://" + CONFIGURED_BUCKET + "/registered";
    externalLocationsApi.createExternalLocation(
        new CreateExternalLocation()
            .name("registration_storage")
            .url(scheme + "://" + CONFIGURED_BUCKET)
            .credentialName(AWS_CREDENTIAL_NAME));
    Path local = testDirectoryRoot.resolve("registered");
    mappingFileOperations.mapLocation(NormalizedURL.from(root), local);
    Path metadata = local.resolve("metadata/v1.metadata.json");
    Files.createDirectories(metadata.getParent());
    TableMetadata original =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            root,
            Map.of());
    Files.writeString(metadata, TableMetadataParser.toJson(original));
    byte[] bytes = Files.readAllBytes(metadata);
    var registered =
        icebergClient.registerTable(
            TestUtils.CATALOG_NAME,
            TestUtils.SCHEMA_NAME,
            ImmutableRegisterTableRequest.builder()
                .name("registered")
                .metadataLocation(root + "/metadata/v1.metadata.json")
                .build());
    assertThat(registered.config()).containsEntry(credentialKey, credentialValue);
    assertThat(registered.tableMetadata().location()).isEqualTo(root);
    assertThat(registered.tableMetadata().uuid()).isEqualTo(original.uuid());
    var table =
        new TablesApi(TestUtils.createApiClient(serverConfig))
            .getTable(
                TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".registered",
                null,
                null,
                null);
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(TableInfoDAO.class, UUID.fromString(table.getTableId())).getUrl())
          .isEqualTo(root);
    }
    assertThat(Files.readAllBytes(metadata)).isEqualTo(bytes);
  }

  /**
   * Exercises every credential-vending path against a single cloud-rooted table for one scheme:
   * create (write), load (read), {@code /credentials} (refresh), and cleanup (last, since it
   * deletes). Each runs against its own server, so the one-mapping-per-instance limit is respected.
   * Throughout, the fake FileIO requires the credential UC vends before it touches the mapped local
   * storage, and each REST response is checked to carry that same credential.
   */
  @ParameterizedTest
  @MethodSource("cloudCredentialCases")
  public void testCredentialVending(String scheme, String credentialKey, String credentialValue)
      throws Exception {
    // ADLS locations carry a container@account.dfs.core.windows.net authority; s3/gs are
    // bucket-only. The account segment must be CONFIGURED_BUCKET so the mock Azure vendor matches.
    String bucketPrefix =
        switch (scheme) {
          case "abfs", "abfss" ->
              scheme + "://test-container@" + CONFIGURED_BUCKET + ".dfs.core.windows.net";
          default -> scheme + "://" + CONFIGURED_BUCKET;
        };
    String subdir = scheme + "catalog";
    String root = bucketPrefix + testDirectoryRoot.toAbsolutePath() + "/" + subdir;
    if (scheme.equals("s3") || scheme.equals("gs")) {
      root += "/sales%20data/value=%2F%25";
    }
    createCloudCatalog(CLOUD_CATALOG, root, testDirectoryRoot.toAbsolutePath().resolve(subdir));
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    // createTable (write path): vends and validates the credential, writes metadata to the mapped
    // local dir, and returns the credential plus the cloud metadata location.
    LoadTableResponse created =
        icebergClient.createTable(
            CLOUD_CATALOG,
            TestUtils.SCHEMA_NAME,
            CreateTableRequest.builder()
                .withName(TestUtils.TABLE_NAME)
                .withSchema(schema)
                .withLocation(root + "/ext_iceberg")
                .build());
    String metadata = created.tableMetadata().metadataFileLocation();
    assertThat(metadata).startsWith(bucketPrefix).contains("/metadata/00000-");
    assertThat(Files.exists(localPathOf(metadata))).isTrue();
    assertThat(created.config()).containsEntry(credentialKey, credentialValue);

    // loadTable (read path): reads the metadata back through the fake FileIO (which requires the
    // vended credential) and hands the client the same credential.
    LoadTableResponse loaded =
        icebergClient.loadTable(CLOUD_CATALOG, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertThat(loaded.tableMetadata().metadataFileLocation()).startsWith(bucketPrefix);
    assertThat(loaded.config()).containsEntry(credentialKey, credentialValue);

    // /credentials (refresh path): vends the credential straight to the client, scoped to the
    // table.
    LoadCredentialsResponse response =
        icebergClient.loadCredentials(CLOUD_CATALOG, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertThat(response.credentials()).hasSize(1);
    Credential credential = response.credentials().get(0);
    assertThat(credential.prefix()).startsWith(bucketPrefix).contains("/ext_iceberg");
    assertThat(credential.config()).containsEntry(credentialKey, credentialValue);

    // Storage cleanup (last, since it deletes): the decorator vends and validates read/write
    // credentials and rewrites the cloud prefix to the mapped local dir, so the metadata is visible
    // through the cloud location and then removable.
    String tableLocation = created.tableMetadata().location();
    String prefix = tableLocation + "/";
    try (SupportsPrefixOperations cleanup =
        mappingFileOperations.getCleanupFileIO(
            NormalizedURL.from(tableLocation),
            UUID.randomUUID(),
            CooperativeDeadline.NO_DEADLINE)) {
      assertThat(cleanup.listPrefix(prefix).iterator().hasNext()).isTrue();
      cleanup.deletePrefix(prefix);
      assertThat(cleanup.listPrefix(prefix).iterator().hasNext()).isFalse();
    }
  }

  /**
   * A FileIO vended for SELECT alone refuses writes, the way read-only cloud credentials would,
   * while SELECT + UPDATE vends a writable one for the same location. This guards the harness's
   * read-only modeling, so a write reaching storage in another test proves UC vended write access
   * rather than the fake silently allowing it.
   */
  @Test
  public void readOnlyVendedFileIoRejectsWrites() {
    String root = "s3://" + CONFIGURED_BUCKET + testDirectoryRoot.toAbsolutePath() + "/readonly";
    createCloudCatalog(CLOUD_CATALOG, root, testDirectoryRoot.toAbsolutePath().resolve("readonly"));
    NormalizedURL location = NormalizedURL.from(root);
    String file = root + "/data.parquet";

    FileIO readOnly = mappingFileOperations.getFileIO(location, CredentialContext.READ_ONLY);
    assertThatThrownBy(() -> readOnly.newOutputFile(file))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("read-only");
    assertThatThrownBy(() -> readOnly.deleteFile(file))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("read-only");

    FileIO readWrite = mappingFileOperations.getFileIO(location, CredentialContext.READ_WRITE);
    assertThatCode(() -> readWrite.newOutputFile(file)).doesNotThrowAnyException();
  }

  /** With authorization off, audit records for the vended credentials carry no user. */
  @Test
  public void auditRecordsCredentialsWithoutUser() throws Exception {
    String root = "s3://" + CONFIGURED_BUCKET + testDirectoryRoot.toAbsolutePath() + "/audit";
    createCloudCatalog(CLOUD_CATALOG, root, testDirectoryRoot.toAbsolutePath().resolve("audit"));
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    icebergClient.createTable(
        CLOUD_CATALOG,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder().withName(TestUtils.TABLE_NAME).withSchema(schema).build());
    icebergClient.loadTable(CLOUD_CATALOG, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);

    assertThat(CapturingAuditSink.RECORDS)
        .isNotEmpty()
        .allSatisfy(
            r -> {
              assertThat(r.getAction()).isEqualTo(AuditRecord.Action.ISSUE_CREDENTIAL);
              assertThat(r.getUser()).isNull(); // authorization off: no user
              assertThat(r.getLocation()).startsWith("s3://");
              assertThat(r.getRequestId()).isNotBlank(); // joins to the server.log lines
            });
  }

  /** A local table has no credential to vend, but loading it is recorded like other vends. */
  @Test
  public void auditRecordsLocalTableLoadWithoutExpiry() throws Exception {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    icebergClient.createTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder().withName(TestUtils.TABLE_NAME).withSchema(schema).build());
    CapturingAuditSink.reset();
    icebergClient.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);

    assertThat(CapturingAuditSink.RECORDS)
        .singleElement()
        .satisfies(
            r -> {
              assertThat(r.getAction()).isEqualTo(AuditRecord.Action.ISSUE_CREDENTIAL);
              assertThat(r.getPurpose()).isEqualTo(AuditRecord.Purpose.CLIENT);
              assertThat(r.getLocation()).startsWith("file:");
              assertThat(r.getExpiresAt()).isNull(); // nothing was issued
            });
  }
}
