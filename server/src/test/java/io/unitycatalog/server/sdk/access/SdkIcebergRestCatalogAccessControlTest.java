package io.unitycatalog.server.sdk.access;

import static io.unitycatalog.server.service.credential.CredentialContext.READ_WRITE;
import static io.unitycatalog.server.utils.TestUtils.assertApiExceptionStatusOnly;
import static io.unitycatalog.server.utils.TestUtils.assertIcebergApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.RequestHeaders;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.api.VolumesApi;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateVolumeRequestContent;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.PermissionsChange;
import io.unitycatalog.client.model.Privilege;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdateExternalLocation;
import io.unitycatalog.client.model.UpdatePermissions;
import io.unitycatalog.client.model.VolumeType;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.StorageCleanupTaskRepository;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.IcebergTestUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.metrics.ImmutableScanReport;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.metrics.ScanMetricsResult;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.invocation.InvocationOnMock;

/**
 * Exhaustive access-control tests for the Iceberg REST catalog endpoints, driving each through
 * {@link IcebergRestClient} (one per test user) to exercise every branch of its authorization
 * expression. Resources are created in create-then-use order; in-body section comments document
 * each expression and case.
 */
public class SdkIcebergRestCatalogAccessControlTest extends SdkAccessControlBaseCRUDTest {

  private static final String CAT = TestUtils.CATALOG_NAME2;
  private static final String SCHEMA = TestUtils.SCHEMA_NAME2; // created by setup, owned by p1
  private static final String SCHEMA_P2 = "sch_p2"; // created via createNamespace, owned by p2
  private static final String SCHEMA_R2 = "sch_r2"; // created via createNamespace, owned by r2
  private static final String CREATOR_ONLY = "creator-only@localhost";
  private static final Map<String, String> CREDENTIAL_CONFIG =
      Map.of(S3FileIOProperties.ACCESS_KEY_ID, "test-key");
  private static final Map<String, String> READ_WRITE_CREDENTIAL_CONFIG =
      Map.of(S3FileIOProperties.ACCESS_KEY_ID, "test-write-key");

  private FileOperations registrationFileOperations;

  @Override
  protected FileOperations decorateFileOperations(FileOperations fileOperations) {
    FileOperations operations = spy(fileOperations);
    registrationFileOperations = operations;
    // Keep metadata files local and make successful credential responses visible.
    doAnswer(SdkIcebergRestCatalogAccessControlTest::stubbedFileIOConfig)
        .when(operations)
        .getFileIOConfig(any(), any(), any());
    doAnswer(SdkIcebergRestCatalogAccessControlTest::stubbedFileIOConfig)
        .when(operations)
        .getFileIOConfig(any(), any(), any(), any());
    return operations;
  }

  /**
   * The stubbed config for a privilege. A staged create's refresh endpoint is passed through, so
   * the test can follow it as a client does.
   */
  private static Map<String, String> stubbedFileIOConfig(InvocationOnMock invocation) {
    Map<String, String> config =
        READ_WRITE.equals(invocation.getArgument(1))
            ? READ_WRITE_CREDENTIAL_CONFIG
            : CREDENTIAL_CONFIG;
    Optional<String> endpoint = invocation.getArgument(2);
    if (endpoint.isEmpty()
        || !(endpoint.get().startsWith("v1/staging-tables/")
            || endpoint.get().contains("/staged-credentials?"))) {
      return config;
    }
    Map<String, String> withEndpoint = new HashMap<>(config);
    withEndpoint.put(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT, endpoint.get());
    return withEndpoint;
  }

  @Test
  @SneakyThrows
  public void testRegisterTableAccessControl() {
    createCommonTestUsers();
    setupCommonCatalogAndSchema(CAT, SCHEMA);
    IcebergRestClient reader = icebergClientFor(REGULAR_1);
    Path root = testDirectoryRoot.resolve("registration");
    createExternalLocationWithCredential(
        "registration_credential", "registration_storage", root.toUri().toString());
    Path file = registrationMetadata(root.resolve("orders"));
    var request =
        ImmutableRegisterTableRequest.builder()
            .name("orders")
            .metadataLocation(file.toString())
            .build();
    grantPermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    grantPermissions(
        REGULAR_1,
        SecurableType.SCHEMA,
        CAT + "." + SCHEMA,
        Privileges.CREATE_TABLE,
        Privileges.USE_SCHEMA);
    assertDenied(() -> reader.registerTable(CAT, SCHEMA, request));
    // A configured raw storage root does not grant access to files outside its assigned location.
    grantPermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privileges.CREATE_SCHEMA);
    grantPermissions(
        REGULAR_1,
        SecurableType.EXTERNAL_LOCATION,
        "registration_storage",
        Privileges.CREATE_MANAGED_STORAGE);
    new SchemasApi(TestUtils.createApiClient(createTestUserServerConfig(REGULAR_1)))
        .createSchema(
            new CreateSchema()
                .catalogName(CAT)
                .name("raw_storage")
                .storageRoot(root.toUri().toString()));
    assertDenied(() -> reader.registerTable(CAT, "raw_storage", request));
    grantPermissions(
        REGULAR_1,
        SecurableType.EXTERNAL_LOCATION,
        "registration_storage",
        Privileges.CREATE_MANAGED_STORAGE,
        Privileges.READ_FILES,
        Privileges.WRITE_FILES);
    Path managedFile =
        registrationMetadata(testDirectoryRoot.resolve("__unitystorage/managed_registration"));
    var managedRequest =
        ImmutableRegisterTableRequest.builder()
            .name("managed_registration")
            .metadataLocation(managedFile.toString())
            .build();
    for (var required :
        Map.of(
                Privilege.USE_CATALOG, SecurableType.CATALOG,
                Privilege.USE_SCHEMA, SecurableType.SCHEMA,
                Privilege.CREATE_TABLE, SecurableType.SCHEMA,
                Privilege.CREATE_MANAGED_STORAGE, SecurableType.EXTERNAL_LOCATION,
                Privilege.READ_FILES, SecurableType.EXTERNAL_LOCATION,
                Privilege.WRITE_FILES, SecurableType.EXTERNAL_LOCATION)
            .entrySet()) {
      Privilege missing = required.getKey();
      SecurableType type = required.getValue();
      String fullName =
          switch (type) {
            case CATALOG -> CAT;
            case SCHEMA -> CAT + "." + SCHEMA;
            default -> "registration_storage";
          };
      grantsApi.update(
          type,
          fullName,
          new UpdatePermissions()
              .changes(
                  List.of(
                      new PermissionsChange()
                          .principal(REGULAR_1)
                          .add(List.of())
                          .remove(List.of(missing)))));
      assertDenied(() -> reader.registerTable(CAT, SCHEMA, request));
      if (type != SecurableType.EXTERNAL_LOCATION) {
        assertDenied(() -> reader.registerTable(CAT, SCHEMA, managedRequest));
      }
      grantPermissions(
          REGULAR_1,
          type,
          fullName,
          Privileges.fromPrivilege(
              io.unitycatalog.server.model.Privilege.fromValue(missing.getValue())));
    }
    assertThat(reader.registerTable(CAT, SCHEMA, request).config())
        .containsAllEntriesOf(READ_WRITE_CREDENTIAL_CONFIG);
    assertStoredRegistrationAuthorization();
    assertThat(reader.loadTable(CAT, SCHEMA, "orders").config())
        .containsAllEntriesOf(READ_WRITE_CREDENTIAL_CONFIG);
    reader.dropTable(CAT, SCHEMA, "orders");

    // Schema and location ownership satisfy both tiers without individual grants.
    new ExternalLocationsApi(TestUtils.createApiClient(adminConfig))
        .updateExternalLocation(
            "registration_storage", new UpdateExternalLocation().owner(PRINCIPAL_1));
    Path ownerFile = registrationMetadata(root.resolve("owner_table"));
    icebergClientFor(PRINCIPAL_1)
        .registerTable(
            CAT,
            SCHEMA,
            ImmutableRegisterTableRequest.builder()
                .name("owner_table")
                .metadataLocation(ownerFile.toString())
                .build());

    // CREATE_TABLE grants access to the destination's managed root without external-file grants.
    reader.registerTable(CAT, SCHEMA, managedRequest);
  }

  private void assertStoredRegistrationAuthorization() {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      TableInfoDAO table =
          session
              .createSelectionQuery("FROM TableInfoDAO WHERE name = 'orders'", TableInfoDAO.class)
              .getSingleResult();
      UserDAO owner =
          session
              .createSelectionQuery("FROM UserDAO WHERE email = :email", UserDAO.class)
              .setParameter("email", REGULAR_1)
              .getSingleResult();
      assertThat(
              session
                  .createNativeQuery(
                      "SELECT count(*) FROM casbin_rule WHERE ptype = 'p' AND v0 = :owner AND v1 ="
                          + " :table AND v2 = :privilege",
                      Long.class)
                  .setParameter("owner", owner.getId().toString())
                  .setParameter("table", table.getId().toString())
                  .setParameter("privilege", Privileges.OWNER.getValue())
                  .getSingleResult())
          .isOne();
      assertThat(
              session
                  .createNativeQuery(
                      "SELECT count(*) FROM casbin_rule WHERE ptype = 'g2' AND v0 = :schema AND v1"
                          + " = :table",
                      Long.class)
                  .setParameter("schema", table.getSchemaId().toString())
                  .setParameter("table", table.getId().toString())
                  .getSingleResult())
          .isOne();
      assertThat(
              session
                  .createNativeQuery(
                      "SELECT count(*) FROM casbin_rule WHERE ptype = 'g2' AND v1 = :table",
                      Long.class)
                  .setParameter("table", table.getId().toString())
                  .getSingleResult())
          .isOne();
    }
  }

  @Test
  public void retiredDirectoriesAllowDisjointNamespacesAndLocationLifecycle() throws Exception {
    createCommonTestUsers();
    setupCommonCatalogAndSchema(CAT, SCHEMA);
    Path root = testDirectoryRoot.resolve("retired_storage");
    createExternalLocationWithCredential(
        "retired_credential", "retired_storage", root.toUri().toString());
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      var task =
          new StorageCleanupTaskRepository(hibernateConfigurator.getSessionFactory())
              .create(
                  session,
                  ManagedResourceType.REGISTERED_TABLE,
                  UUID.randomUUID(),
                  "retired",
                  root.resolve("orders").toUri().toString());
      task.setCompletedAt(new Date());
      session.getTransaction().commit();
    }
    var api = TestUtils.createApiClient(adminConfig);
    grantPermissions(
        PRINCIPAL_1,
        SecurableType.EXTERNAL_LOCATION,
        "retired_storage",
        Privileges.CREATE_MANAGED_STORAGE);
    var schemas =
        new SchemasApi(TestUtils.createApiClient(createTestUserServerConfig(PRINCIPAL_1)));
    var catalogs = new CatalogsApi(api);
    assertThat(
            schemas
                .createSchema(
                    new CreateSchema()
                        .catalogName(CAT)
                        .name("disjoint")
                        .storageRoot(root.toString()))
                .getStorageLocation())
        .startsWith(NormalizedURL.from(root.toUri()) + "/__unitystorage/schemas/");
    assertThat(
            catalogs
                .createCatalog(new CreateCatalog().name("disjoint").storageRoot(root.toString()))
                .getStorageLocation())
        .startsWith(NormalizedURL.from(root.toUri()) + "/__unitystorage/catalogs/");
    TestUtils.assertPermissionDenied(
        () ->
            schemas.createSchema(
                new CreateSchema()
                    .catalogName(CAT)
                    .name("overlap")
                    .storageRoot(root.resolve("orders").toString())),
        "retired registered directory");
    var credentials = new TemporaryCredentialsApi(api);
    for (PathOperation operation :
        List.of(
            PathOperation.PATH_READ,
            PathOperation.PATH_READ_WRITE,
            PathOperation.PATH_CREATE_TABLE)) {
      TestUtils.assertPermissionDenied(
          () ->
              credentials.generateTemporaryPathCredentials(
                  new GenerateTemporaryPathCredential().url(root.toString()).operation(operation)),
          "retired registered directory");
    }
    schemas.deleteSchema(CAT + ".disjoint", true);
    catalogs.deleteCatalog("disjoint", true);
    var locations = new ExternalLocationsApi(api);
    assertThat(
            locations
                .updateExternalLocation(
                    "retired_storage",
                    new UpdateExternalLocation().url(root.resolve("sibling").toUri().toString()))
                .getUrl())
        .isEqualTo(NormalizedURL.from(root.resolve("sibling").toUri()).toString());
    locations.deleteExternalLocation("retired_storage", false);
  }

  private static Path registrationMetadata(Path directory) throws Exception {
    Path file = directory.resolve("metadata/v1.metadata.json");
    Files.createDirectories(file.getParent());
    Files.writeString(
        file,
        TableMetadataParser.toJson(
            TableMetadata.newTableMetadata(
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                PartitionSpec.unpartitioned(),
                NormalizedURL.from(directory.toUri()).toString(),
                Map.of())));
    return file;
  }

  @ParameterizedTest
  @ValueSource(strings = {"metadata", "manifests", "overlap", "url"})
  public void registrationRechecksStorageWithoutSideEffects(String change) throws Exception {
    createCommonTestUsers();
    String importerId = createTestUser(CREATOR_ONLY).getId();
    setupCommonCatalogAndSchema(CAT, SCHEMA);
    Path root = testDirectoryRoot.resolve("registration");
    createExternalLocationWithCredential(
        "registration_credential", "registration_storage", root.toUri().toString());
    grantPermissions(CREATOR_ONLY, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    grantPermissions(
        CREATOR_ONLY,
        SecurableType.SCHEMA,
        CAT + "." + SCHEMA,
        Privileges.USE_SCHEMA,
        Privileges.CREATE_TABLE);
    grantPermissions(
        CREATOR_ONLY,
        SecurableType.EXTERNAL_LOCATION,
        "registration_storage",
        Privileges.CREATE_MANAGED_STORAGE,
        Privileges.READ_FILES,
        Privileges.WRITE_FILES);
    Path file;
    var source =
        IcebergTestUtils.createTable(
            change.equals("url") ? root.resolve("narrow/orders") : root.resolve("orders"),
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    try (var ignored = source.io()) {
      source
          .newFastAppend()
          .appendFile(
              DataFiles.builder(source.spec())
                  .withPath(source.location() + "/data/record.avro")
                  .withFormat("avro")
                  .withFileSizeInBytes(1)
                  .withRecordCount(1)
                  .build())
          .commit();
      file =
          Path.of(NormalizedURL.from(source.operations().current().metadataFileLocation()).toUri());
    }
    byte[] original = Files.readAllBytes(file);
    ExternalLocationsApi locations = new ExternalLocationsApi(adminApiClient);
    String originalId = locations.getExternalLocation("registration_storage", null).getId();
    grantPermissions(
        PRINCIPAL_1,
        SecurableType.EXTERNAL_LOCATION,
        "registration_storage",
        Privileges.CREATE_EXTERNAL_VOLUME);
    var volumes =
        new VolumesApi(TestUtils.createApiClient(createTestUserServerConfig(PRINCIPAL_1)));
    AtomicInteger reads = new AtomicInteger();
    int changeAtRead = 1;
    org.mockito.stubbing.Answer<Object> changeStorage =
        invocation -> {
          if (reads.incrementAndGet() == changeAtRead) {
            // The later cases mutate after the service's discovered-root check.
            if (change.equals("overlap")) {
              volumes.createVolume(
                  new CreateVolumeRequestContent()
                      .catalogName(CAT)
                      .schemaName(SCHEMA)
                      .name("conflicting_volume")
                      .volumeType(VolumeType.EXTERNAL)
                      .storageLocation(root.resolve("orders").toString()));
            } else if (change.equals("url")) {
              assertThat(
                      locations
                          .updateExternalLocation(
                              "registration_storage",
                              new UpdateExternalLocation()
                                  .url(root.resolve("narrow").toUri().toString()))
                          .getId())
                  .isEqualTo(originalId);
            } else {
              locations.deleteExternalLocation("registration_storage", false);
              assertThat(
                      locations
                          .createExternalLocation(
                              new CreateExternalLocation()
                                  .name("registration_storage")
                                  .credentialName("registration_credential")
                                  .url(root.toUri().toString()))
                          .getId())
                  .isNotEqualTo(originalId);
            }
          }
          return invocation.callRealMethod();
        };
    if (change.equals("metadata")) {
      doAnswer(changeStorage).when(registrationFileOperations).getFileIO(any(), any(), any());
    } else {
      doAnswer(changeStorage)
          .when(registrationFileOperations)
          .getFileIOConfig(any(), any(), any(), any());
    }

    assertIcebergApiException(
        () ->
            icebergClientFor(CREATOR_ONLY)
                .registerTable(
                    CAT,
                    SCHEMA,
                    ImmutableRegisterTableRequest.builder()
                        .name("orders")
                        .metadataLocation(file.toString())
                        .build()),
        change.equals("overlap") ? 400 : 503,
        change.equals("overlap")
            ? "The path overlaps an existing table, volume"
            : "The registration storage boundary changed; retry the request.");
    assertThat(reads.get()).isGreaterThanOrEqualTo(changeAtRead);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(
              session
                  .createSelectionQuery(
                      "SELECT count(*) FROM TableInfoDAO WHERE name = 'orders'", Long.class)
                  .getSingleResult())
          .isZero();
      assertThat(
              session
                  .createNativeQuery(
                      "SELECT count(*) FROM casbin_rule WHERE ptype = 'p' AND v0 = :principal AND"
                          + " v2 = :owner",
                      Long.class)
                  .setParameter("principal", importerId)
                  .setParameter("owner", Privileges.OWNER.getValue())
                  .getSingleResult())
          .isZero();
    }
    assertThat(Files.readAllBytes(file)).isEqualTo(original);
  }

  @Test
  @SneakyThrows
  public void testIcebergRestCatalogAccessControl() {
    createCommonTestUsers();
    createTestUser(CREATOR_ONLY);
    setupCommonCatalogAndSchema(CAT, SCHEMA); // principal-1 owns CAT + SCHEMA

    IcebergRestClient admin = new IcebergRestClient(adminConfig);
    IcebergRestClient p1 = icebergClientFor(PRINCIPAL_1);
    IcebergRestClient p2 = icebergClientFor(PRINCIPAL_2);
    IcebergRestClient r1 = icebergClientFor(REGULAR_1);
    IcebergRestClient r2 = icebergClientFor(REGULAR_2);
    IcebergRestClient creatorOnly = icebergClientFor(CREATOR_ONLY);

    // ===== config (GET_CATALOG) =====
    assertDenied(() -> r1.config(CAT)); // no access -> deny
    admin.config(CAT); // metastore OWNER
    p1.config(CAT); // catalog OWNER
    grantPermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    r1.config(CAT); // catalog USE_CATALOG

    // ===== createNamespace (CREATE_SCHEMA) -- creates the schemas reused below =====
    p1.createNamespace(CAT, "sch_p1b"); // catalog OWNER
    assertDenied(() -> r2.createNamespace(CAT, SCHEMA_R2)); // no USE_CATALOG / CREATE_SCHEMA
    grantPermissions(REGULAR_2, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    assertDenied(() -> r2.createNamespace(CAT, SCHEMA_R2)); // USE_CATALOG only, no CREATE_SCHEMA
    grantPermissions(REGULAR_2, SecurableType.CATALOG, CAT, Privileges.CREATE_SCHEMA);
    r2.createNamespace(CAT, SCHEMA_R2); // USE_CATALOG + CREATE_SCHEMA -> r2 owns SCHEMA_R2
    grantPermissions(CREATOR_ONLY, SecurableType.CATALOG, CAT, Privileges.CREATE_SCHEMA);
    assertDenied(() -> creatorOnly.createNamespace(CAT, "sch_co")); // CREATE_SCHEMA, no USE_CATALOG
    grantPermissions(PRINCIPAL_2, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    grantPermissions(PRINCIPAL_2, SecurableType.CATALOG, CAT, Privileges.CREATE_SCHEMA);
    p2.createNamespace(CAT, SCHEMA_P2); // USE_CATALOG + CREATE_SCHEMA -> p2 owns SCHEMA_P2

    // ===== loadNamespace (GET_SCHEMA) =====
    admin.loadNamespace(CAT, SCHEMA); // metastore OWNER
    p1.loadNamespace(CAT, SCHEMA); // catalog OWNER
    p2.loadNamespace(CAT, SCHEMA_P2); // schema OWNER + catalog USE_CATALOG
    assertDenied(() -> r1.loadNamespace(CAT, SCHEMA)); // USE_CATALOG only -> deny
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.USE_SCHEMA);
    r1.loadNamespace(CAT, SCHEMA); // schema USE_SCHEMA + catalog USE_CATALOG
    // USE_SCHEMA without USE_CATALOG -> deny (creator-only never receives USE_CATALOG).
    grantPermissions(CREATOR_ONLY, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.USE_SCHEMA);
    assertDenied(() -> creatorOnly.loadNamespace(CAT, SCHEMA));

    // ===== listNamespaces filter (GET_SCHEMA) =====
    assertThat(namespaces(admin)).contains(SCHEMA, SCHEMA_P2, SCHEMA_R2); // metastore sees all
    assertThat(namespaces(p1)).contains(SCHEMA, SCHEMA_P2, SCHEMA_R2); // catalog owner sees all
    assertThat(namespaces(p2)).contains(SCHEMA_P2).doesNotContain(SCHEMA); // owns only SCHEMA_P2
    assertThat(namespaces(r1)).contains(SCHEMA).doesNotContain(SCHEMA_P2); // USE_SCHEMA on SCHEMA
    assertThat(namespaces(r2)).contains(SCHEMA_R2).doesNotContain(SCHEMA); // owns only SCHEMA_R2
    // Paged, each page is filtered on its own: one per page, the pages holding a schema the caller
    // cannot read come back empty but keep their token, so following it yields the same listing.
    assertThat(pagedNamespaces(r2)).containsExactlyInAnyOrderElementsOf(namespaces(r2));

    // ===== namespaceExists (GET_SCHEMA) -- HEAD, so denials are body-less =====
    assertThat(p1.namespaceExists(CAT, SCHEMA)).isTrue(); // catalog OWNER
    assertThat(r1.namespaceExists(CAT, SCHEMA)).isTrue(); // schema USE_SCHEMA + catalog USE_CATALOG
    // USE_SCHEMA without USE_CATALOG -> deny (creator-only never receives USE_CATALOG).
    assertApiExceptionStatusOnly(() -> creatorOnly.namespaceExists(CAT, SCHEMA), 403);

    // ===== createTable (CREATE_TABLE, #table_type from IcebergCreateTableTypeExtractor) =====
    // catalog tier deny: creator-only has CREATE_SCHEMA + USE_SCHEMA but no USE_CATALOG/OWNER.
    assertDenied(() -> createTable(creatorOnly, SCHEMA, "ct_deny_cat"));
    // schema tier deny: regular-2 has USE_CATALOG but no schema OWNER / USE_SCHEMA+CREATE_TABLE.
    assertDenied(() -> createTable(r2, SCHEMA, "ct_deny_schema"));
    // catalog + schema OWNER (principal-1 owns CAT and SCHEMA) -> allowed.
    createTable(p1, SCHEMA, "ct_owner");
    // schema OWNER with catalog USE_CATALOG (principal-2): a managed create (no location, so
    // #table_type is MANAGED and the external-location check is skipped).
    createTable(p2, SCHEMA_P2, "tbl_p2");
    // USE_SCHEMA + CREATE_TABLE lets regular-1 create (and own what it creates). External-table
    // tier is a 2x2: {path under a registered external location?} x {holds CREATE_EXTERNAL_TABLE?}.
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.CREATE_TABLE);
    Path externalLocation = testDirectoryRoot.resolve("ac_external_location");
    createExternalLocationWithCredential("ac_cred", "ac_el", externalLocation.toUri().toString());
    String registeredPathA = externalLocation.resolve("t1").toUri().toString();
    String registeredPathB = externalLocation.resolve("t2").toUri().toString();
    // unregistered path, no CREATE_EXTERNAL_TABLE -> allowed (also the table-OWNER fixture)
    String r1OwnLocation = tmpLocation("tbl_r1own");
    createTable(r1, SCHEMA, "tbl_r1own", r1OwnLocation);
    // inside that table -> denied by the overlap check; with an escape the overlap check would
    // not see ("%74bl" is "tbl"), rejected before it
    String r1Own = NormalizedURL.from(r1OwnLocation).toString();
    assertDenied(() -> createTable(r2, SCHEMA_R2, "ct_overlap_deny", r1Own + "/sub1"));
    assertIcebergApiException(
        () ->
            createTable(
                r2,
                SCHEMA_R2,
                "ct_overlap_escaped",
                r1Own.replace("/tbl_r1own_", "/%74bl_r1own_") + "/sub2"),
        400,
        "unneeded escapes");
    assertThat(Path.of(NormalizedURL.from(r1Own).toUri()).resolve("sub2")).doesNotExist();
    // registered path, no CREATE_EXTERNAL_TABLE -> denied
    assertDenied(() -> createTable(r1, SCHEMA, "ct_reg_deny", registeredPathA));
    grantPermissions(
        REGULAR_1, SecurableType.EXTERNAL_LOCATION, "ac_el", Privileges.CREATE_EXTERNAL_TABLE);
    // registered path, with CREATE_EXTERNAL_TABLE -> allowed
    createTable(r1, SCHEMA, "ct_reg_ok", registeredPathB);
    // unregistered path, with CREATE_EXTERNAL_TABLE -> still allowed (#external_location == null)
    createTable(r1, SCHEMA, "ct_unreg_ok", tmpLocation("ct_unreg_ok"));

    // ===== loadTable / tableExists (GET_TABLE), with a separate credential read check =====
    // Metadata access does not authorize storage credentials.
    createTable(p1, SCHEMA, "tbl_none");
    assertMetadataOnly(admin.loadTable(CAT, SCHEMA, "tbl_none"));
    assertDenied(() -> admin.loadCredentials(CAT, SCHEMA, "tbl_none"));
    assertThat(admin.tableExists(CAT, SCHEMA, "tbl_none")).isTrue(); // metadata access remains
    assertDenied(() -> r1.loadTable(CAT, SCHEMA, "tbl_none")); // no table privilege
    // tableExists is a HEAD request, so its denial is body-less (no Iceberg ErrorResponse).
    assertApiExceptionStatusOnly(() -> r1.tableExists(CAT, SCHEMA, "tbl_none"), 403);

    // Catalog ownership satisfies the catalog tier, not the schema or table tiers.
    assertMetadataOnly(p1.loadTable(CAT, SCHEMA_P2, "tbl_p2"));
    assertDenied(() -> p1.loadCredentials(CAT, SCHEMA_P2, "tbl_p2"));
    assertThat(p1.tableExists(CAT, SCHEMA_P2, "tbl_p2")).isTrue();
    grantPermissions(
        PRINCIPAL_1, SecurableType.SCHEMA, CAT + "." + SCHEMA_P2, Privileges.USE_SCHEMA);
    assertMetadataOnly(p1.loadTable(CAT, SCHEMA_P2, "tbl_p2"));
    assertDenied(() -> p1.loadCredentials(CAT, SCHEMA_P2, "tbl_p2"));

    WebClient conditionalClient =
        WebClient.builder(serverConfig.getServerUrl())
            .addHeader(HttpHeaderNames.AUTHORIZATION, "Bearer " + createTestJwtToken(PRINCIPAL_1))
            .build();
    String tablePath =
        "/api/2.1/unity-catalog/iceberg/v1/catalogs/"
            + CAT
            + "/namespaces/"
            + SCHEMA_P2
            + "/tables/tbl_p2";
    String metadataETag =
        conditionalClient.get(tablePath).aggregate().join().headers().get(HttpHeaderNames.ETAG);
    assertThat(metadataETag).isNotNull();

    // Each grant must update the response: metadata-only, then read-only, then read/write.
    for (Privileges privilege : List.of(Privileges.SELECT, Privileges.MODIFY)) {
      grantPermissions(
          PRINCIPAL_1, SecurableType.TABLE, CAT + "." + SCHEMA_P2 + ".tbl_p2", privilege);
      AggregatedHttpResponse withCredentials =
          conditionalClient
              .execute(
                  RequestHeaders.of(
                      HttpMethod.GET, tablePath, HttpHeaderNames.IF_NONE_MATCH, metadataETag))
              .aggregate()
              .join();
      assertThat(withCredentials.status().code()).as("grant=%s", privilege).isEqualTo(200);
      String credentialETag = withCredentials.headers().get(HttpHeaderNames.ETAG);
      assertThat(credentialETag).isNotNull().isNotEqualTo(metadataETag);
      Map<String, String> expectedConfig =
          privilege == Privileges.SELECT ? CREDENTIAL_CONFIG : READ_WRITE_CREDENTIAL_CONFIG;
      assertThat(p1.loadTable(CAT, SCHEMA_P2, "tbl_p2").config()).isEqualTo(expectedConfig);
      assertThat(p1.loadCredentials(CAT, SCHEMA_P2, "tbl_p2").credentials())
          .singleElement()
          .satisfies(credential -> assertThat(credential.config()).isEqualTo(expectedConfig));
      metadataETag = credentialETag;
    }

    // Schema ownership satisfies the schema tier, not the table tier.
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA_P2, Privileges.USE_SCHEMA);
    grantPermissions(
        REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA_P2, Privileges.CREATE_TABLE);
    createTable(r1, SCHEMA_P2, "tbl_p2_r1");
    assertMetadataOnly(p2.loadTable(CAT, SCHEMA_P2, "tbl_p2_r1"));
    assertDenied(() -> p2.loadCredentials(CAT, SCHEMA_P2, "tbl_p2_r1"));
    grantPermissions(
        PRINCIPAL_2, SecurableType.TABLE, CAT + "." + SCHEMA_P2 + ".tbl_p2_r1", Privileges.SELECT);
    p2.loadTable(CAT, SCHEMA_P2, "tbl_p2_r1");
    p2.loadCredentials(CAT, SCHEMA_P2, "tbl_p2_r1");

    // SELECT permits metadata access; MODIFY alone does not, even with both usage permissions.
    createTable(p1, SCHEMA, "tbl_sel");
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, CAT + "." + SCHEMA + ".tbl_sel", Privileges.SELECT);
    r1.loadTable(CAT, SCHEMA, "tbl_sel"); // table SELECT
    assertThat(r1.tableExists(CAT, SCHEMA, "tbl_sel")).isTrue();
    createTable(p1, SCHEMA, "tbl_mod");
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, CAT + "." + SCHEMA + ".tbl_mod", Privileges.MODIFY);
    assertDenied(() -> r1.loadTable(CAT, SCHEMA, "tbl_mod"));
    assertDenied(() -> r1.loadCredentials(CAT, SCHEMA, "tbl_mod"));
    assertApiExceptionStatusOnly(() -> r1.tableExists(CAT, SCHEMA, "tbl_mod"), 403);

    // A metadata-table identifier (schema.tbl_sel.snapshots) arrives as namespace
    // "schema<0x1F>tbl_sel", which does not exist. With authorization on, the answer is still the
    // table-level 404 Iceberg's client needs to retry it as the snapshots table of tbl_sel.
    assertIcebergApiException(
        () -> admin.loadTable(CAT, SCHEMA + "%1F" + "tbl_sel", "snapshots"),
        404,
        NoSuchTableException.class,
        "Table does not exist");

    // tbl_r1own in SCHEMA, created (hence owned) by regular-1: read via table OWNER.
    r1.loadTable(CAT, SCHEMA, "tbl_r1own"); // table OWNER (creator)

    // ===== loadCredentials (VEND_ICEBERG_TABLE_CREDENTIAL) =====
    p1.loadCredentials(CAT, SCHEMA, "tbl_none"); // table OWNER
    r1.loadCredentials(CAT, SCHEMA, "tbl_sel"); // table SELECT (+ USE_CATALOG + USE_SCHEMA)
    r1.loadCredentials(CAT, SCHEMA, "tbl_r1own"); // table OWNER (+ USE_CATALOG + USE_SCHEMA)
    assertDenied(() -> r1.loadCredentials(CAT, SCHEMA, "tbl_none")); // no table privilege -> 403

    // A metastore administrator must pass all three data-access tiers too.
    grantPermissions(
        "admin", SecurableType.TABLE, CAT + "." + SCHEMA + ".tbl_none", Privileges.SELECT);
    assertMetadataOnly(admin.loadTable(CAT, SCHEMA, "tbl_none"));
    assertDenied(() -> admin.loadCredentials(CAT, SCHEMA, "tbl_none"));
    grantPermissions("admin", SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    assertMetadataOnly(admin.loadTable(CAT, SCHEMA, "tbl_none"));
    assertDenied(() -> admin.loadCredentials(CAT, SCHEMA, "tbl_none"));
    grantPermissions("admin", SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.USE_SCHEMA);
    admin.loadTable(CAT, SCHEMA, "tbl_none");
    admin.loadCredentials(CAT, SCHEMA, "tbl_none");

    // SELECT inherited from a catalog or schema still needs both usage checks.
    grantPermissions(REGULAR_2, SecurableType.CATALOG, CAT, Privileges.SELECT);
    assertDenied(() -> r2.loadTable(CAT, SCHEMA, "tbl_none"));
    grantPermissions(REGULAR_2, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.USE_SCHEMA);
    r2.loadTable(CAT, SCHEMA, "tbl_none");
    r2.loadCredentials(CAT, SCHEMA, "tbl_none");
    grantPermissions(CREATOR_ONLY, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.SELECT);
    assertDenied(() -> creatorOnly.loadTable(CAT, SCHEMA, "tbl_none"));
    grantPermissions(CREATOR_ONLY, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    creatorOnly.loadTable(CAT, SCHEMA, "tbl_none");
    creatorOnly.loadCredentials(CAT, SCHEMA, "tbl_none");

    // ===== listTables filter (GET_TABLE) =====
    // regular-1 sees only tables it owns or has SELECT on; MODIFY alone does not qualify
    // (USE_CATALOG + USE_SCHEMA don't satisfy GET_TABLE per table).
    assertThat(tables(r1, SCHEMA))
        .contains("tbl_sel", "tbl_r1own")
        .doesNotContain("tbl_none", "tbl_mod");
    // catalog owner passes GET_TABLE for every table, so nothing is filtered out.
    assertThat(tables(p1, SCHEMA)).contains("tbl_sel", "tbl_mod", "tbl_none", "tbl_r1own");
    // Paged, as for listNamespaces: tbl_none's page comes back empty and the listing goes on.
    assertThat(pagedTables(r1, SCHEMA)).containsExactlyInAnyOrderElementsOf(tables(r1, SCHEMA));

    // ===== loadView gate (GET_TABLE); the endpoint is a stub that 404s once authorized =====
    assertDenied(() -> r1.loadView(CAT, SCHEMA, "tbl_none")); // no table privilege -> 403
    assertIcebergApiException(
        () -> p1.loadView(CAT, SCHEMA, "tbl_none"), 404); // authz passes -> 404

    // ===== reportMetrics gate (GET_TABLE) =====
    ReportMetricsRequest report = scanReport("tbl_none");
    assertDenied(() -> r1.reportMetrics(CAT, SCHEMA, "tbl_none", report)); // no privilege -> 403
    p1.reportMetrics(CAT, SCHEMA, "tbl_none", report); // catalog OWNER -> report accepted

    // ===== updateTable (UPDATE_ICEBERG_TABLE) =====
    // A staged-create commit (assert-create requirement) is authorized as CREATE_TABLE, not as an
    // update. Managed commit: the location carries the reserved marker, so #table_type is MANAGED
    // and the external-location check is skipped.
    TableMetadata stagedManaged = stageCreate(p1, SCHEMA, "uc_managed_ok", null);
    p1.updateTable(
        CAT, SCHEMA, "uc_managed_ok", commitCreate(stagedManaged)); // catalog + schema OWNER
    // A separate staged create that regular-2 (USE_CATALOG only, no schema create) may not commit:
    // the create policy's schema tier denies it before the staging row is touched.
    TableMetadata stagedDeny = stageCreate(p1, SCHEMA, "uc_managed_deny", null);
    assertDenied(() -> r2.updateTable(CAT, SCHEMA, "uc_managed_deny", commitCreate(stagedDeny)));
    // External commit: a non-marker location takes the external branch. An unregistered path
    // leaves #external_location null, so regular-1 (schema USE_SCHEMA + CREATE_TABLE) passes.
    TableMetadata stagedExternal =
        stageCreate(r1, SCHEMA, "uc_external_ok", tmpLocation("uc_external_ok"));
    r1.updateTable(CAT, SCHEMA, "uc_external_ok", commitCreate(stagedExternal));
    // Deny (external staged create): the commit-time #external_location / #no_overlap guard is the
    // real check here (a create commit needs no staging row and its set-location need not match
    // one).
    // principal-1 owns CAT + SCHEMA but lacks CREATE_EXTERNAL_TABLE on the registered location.
    assertDenied(
        () -> p1.updateTable(CAT, SCHEMA, "uc_ext_deny_reg", createCommitAt(registeredPathA)));
    // A set-location overlapping an existing table (a data securable) fails #no_overlap, even for
    // regular-1 which does hold CREATE_EXTERNAL_TABLE on that location.
    assertDenied(
        () -> r1.updateTable(CAT, SCHEMA, "uc_ext_deny_overlap", createCommitAt(registeredPathB)));
    // Confused-deputy guard: regular-1 passes the create policy (schema CREATE_TABLE) but may not
    // finalize a managed staged create owned by principal-1 -- the staging-ownership pre-check
    // rejects it before any metadata is written. principal-1 can still finalize its own afterwards.
    LoadTableResponse stagedByP1Response = stageCreateResponse(p1, SCHEMA, "uc_p1_owned", null);
    TableMetadata stagedByP1 = stagedByP1Response.tableMetadata();
    // Only the owner of a staged create may renew its access before the commit, through the
    // refresh endpoint the stage-create response hands out.
    String refreshOfP1 =
        stagedByP1Response.config().get(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT);
    assertThat(p1.refreshCredentials(refreshOfP1).credentials())
        .singleElement()
        .satisfies(
            credential ->
                assertThat(credential.config())
                    .containsAllEntriesOf(READ_WRITE_CREDENTIAL_CONFIG)
                    .containsEntry(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT, refreshOfP1));
    assertDenied(() -> r1.refreshCredentials(refreshOfP1));
    // The staging owner also needs USE_CATALOG and USE_SCHEMA, as for loadCredentials.
    String refreshOfR1 =
        stageCreateResponse(r1, SCHEMA, "uc_r1_staged", null)
            .config()
            .get(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT);
    r1.refreshCredentials(refreshOfR1);
    revokePermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privilege.USE_SCHEMA);
    assertDenied(() -> r1.refreshCredentials(refreshOfR1));
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.USE_SCHEMA);
    revokePermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privilege.USE_CATALOG);
    assertDenied(() -> r1.refreshCredentials(refreshOfR1));
    grantPermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    r1.refreshCredentials(refreshOfR1);
    // An unknown staging ID is answered with 404.
    assertIcebergApiException(
        () ->
            p1.refreshCredentials("v1/staging-tables/%s/credentials".formatted(UUID.randomUUID())),
        404);
    assertIcebergApiException(
        () -> r1.updateTable(CAT, SCHEMA, "uc_p1_owned", commitCreate(stagedByP1)), 403);
    p1.updateTable(CAT, SCHEMA, "uc_p1_owned", commitCreate(stagedByP1));
    // Renewal ends with the commit, even for the owner: the table's own endpoint takes over.
    assertIcebergApiException(() -> p1.refreshCredentials(refreshOfP1), 404);

    // External staged create credential renewal (CREATE_EXTERNAL_TABLE). An external staged create
    // has no staging row, so the refresh endpoint is keyed by catalog, schema, table, and location.
    LoadTableResponse stagedExternalRegisteredResponse =
        stageCreateResponse(r1, SCHEMA, "uc_ext_reg_refresh", registeredPathA);
    String refreshOfExternalRegistered =
        stagedExternalRegisteredResponse
            .config()
            .get(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT);
    assertThat(r1.refreshCredentials(refreshOfExternalRegistered).credentials())
        .singleElement()
        .satisfies(
            credential ->
                assertThat(credential.config())
                    .containsAllEntriesOf(READ_WRITE_CREDENTIAL_CONFIG)
                    .containsEntry(
                        AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT,
                        refreshOfExternalRegistered));
    // Catalog and schema owner without CREATE_EXTERNAL_TABLE on the registered location.
    assertDenied(() -> p1.refreshCredentials(refreshOfExternalRegistered));
    revokePermissions(
        REGULAR_1, SecurableType.EXTERNAL_LOCATION, "ac_el", Privilege.CREATE_EXTERNAL_TABLE);
    assertDenied(() -> r1.refreshCredentials(refreshOfExternalRegistered));
    grantPermissions(
        REGULAR_1, SecurableType.EXTERNAL_LOCATION, "ac_el", Privileges.CREATE_EXTERNAL_TABLE);
    revokePermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privilege.CREATE_TABLE);
    assertDenied(() -> r1.refreshCredentials(refreshOfExternalRegistered));
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.CREATE_TABLE);
    revokePermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privilege.USE_SCHEMA);
    assertDenied(() -> r1.refreshCredentials(refreshOfExternalRegistered));
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, CAT + "." + SCHEMA, Privileges.USE_SCHEMA);
    revokePermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privilege.USE_CATALOG);
    assertDenied(() -> r1.refreshCredentials(refreshOfExternalRegistered));
    grantPermissions(REGULAR_1, SecurableType.CATALOG, CAT, Privileges.USE_CATALOG);
    r1.refreshCredentials(refreshOfExternalRegistered);
    r1.updateTable(
        CAT,
        SCHEMA,
        "uc_ext_reg_refresh",
        commitCreate(stagedExternalRegisteredResponse.tableMetadata()));
    // After the commit the location overlaps the registered table, so renewal is denied and the
    // table's own credentials endpoint takes over.
    assertDenied(() -> r1.refreshCredentials(refreshOfExternalRegistered));
    r1.loadCredentials(CAT, SCHEMA, "uc_ext_reg_refresh");
    // A location overlapping an existing table is denied even under a different table name.
    assertDenied(
        () ->
            r1.refreshCredentials(
                externalStagedCredentialsEndpoint(
                    SCHEMA, "uc_ext_overlap_refresh", registeredPathB)));
    // A managed __unitystorage path is not an external table location.
    assertIcebergApiException(
        () ->
            r1.refreshCredentials(
                externalStagedCredentialsEndpoint(
                    SCHEMA,
                    "uc_ext_managed_refresh",
                    NormalizedURL.from(
                            testDirectoryRoot.resolve("__unitystorage/unused_refresh").toUri())
                        .toString())),
        400);
    // Unregistered path: schema USE_SCHEMA + CREATE_TABLE is enough, because no external location
    // resolves. regular-2 has USE_CATALOG only, so the schema tier denies renewal.
    String unregisteredRefreshLocation = tmpLocation("uc_ext_unreg_refresh");
    String refreshOfExternalUnregistered =
        stageCreateResponse(r1, SCHEMA, "uc_ext_unreg_refresh", unregisteredRefreshLocation)
            .config()
            .get(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT);
    r1.refreshCredentials(refreshOfExternalUnregistered);
    assertDenied(() -> r2.refreshCredentials(refreshOfExternalUnregistered));

    // A regular commit (no assert-create) is authorized as UPDATE_TABLE (TABLE is resolved since
    // #staged_create is false): catalog/schema tier plus a table tier of OWNER, or SELECT + MODIFY.
    p1.updateTable(CAT, SCHEMA, "tbl_sel", setProperty()); // table OWNER
    // USE_CATALOG + USE_SCHEMA but no table privilege: passes catalog/schema, denied at the table.
    assertDenied(() -> r1.updateTable(CAT, SCHEMA, "tbl_none", setProperty()));
    assertDenied(() -> r1.updateTable(CAT, SCHEMA, "tbl_sel", setProperty())); // SELECT only
    assertDenied(() -> r1.updateTable(CAT, SCHEMA, "tbl_mod", setProperty())); // MODIFY only
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, CAT + "." + SCHEMA + ".tbl_mod", Privileges.SELECT);
    r1.updateTable(CAT, SCHEMA, "tbl_mod", setProperty()); // SELECT + MODIFY
    // Bypass regression: a regular commit is authorized against the URL table, never a table the
    // caller names via set-location. regular-1 has no privilege on tbl_none; a set-location under
    // its own ct_reg_ok must not let KeyMapper overwrite #table with the owned table and pass.
    assertDenied(
        () -> r1.updateTable(CAT, SCHEMA, "tbl_none", commitSettingLocation(registeredPathB)));
    // At most one set-location per commit: a staged create carrying two set-location updates is
    // rejected with 400 during authorization, so the authorized location is the one applied.
    UpdateTableRequest twoLocations =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            List.of(
                new MetadataUpdate.SetLocation(tmpLocation("uc_two_loc_a")),
                new MetadataUpdate.SetLocation(tmpLocation("uc_two_loc_b"))));
    assertIcebergApiException(() -> p1.updateTable(CAT, SCHEMA, "uc_two_loc", twoLocations), 400);

    // ===== dropTable (DELETE_TABLE) =====
    // As with reads, each owner drops a table it does NOT own; metastore-owner alone cannot delete.
    createTable(p1, SCHEMA, "tbl_drop_deny"); // owned by principal-1
    assertDenied(() -> admin.dropTable(CAT, SCHEMA, "tbl_drop_deny")); // metastore owner -> deny
    // regular-1 has USE_CATALOG + USE_SCHEMA but no OWNER on the table -> deny.
    assertDenied(() -> r1.dropTable(CAT, SCHEMA, "tbl_drop_deny"));
    p1.dropTable(CAT, SCHEMA_P2, "tbl_p2"); // catalog OWNER (not schema/table owner)
    p2.dropTable(CAT, SCHEMA_P2, "tbl_p2_r1"); // schema OWNER + USE_CATALOG (not table owner)
    r1.dropTable(CAT, SCHEMA, "tbl_r1own"); // table OWNER (creator) + USE_CATALOG + USE_SCHEMA

    // Unregister uses the same DELETE_TABLE gate, but only accepts managed Iceberg tables.
    assertDenied(() -> admin.unregisterTable(CAT, SCHEMA, "tbl_drop_deny"));
    assertDenied(() -> r1.unregisterTable(CAT, SCHEMA, "tbl_drop_deny"));
    createTable(p2, SCHEMA_P2, "unregister_catalog");
    p1.unregisterTable(CAT, SCHEMA_P2, "unregister_catalog"); // catalog OWNER
    grantPermissions(
        REGULAR_1,
        SecurableType.SCHEMA,
        CAT + "." + SCHEMA_P2,
        Privileges.USE_SCHEMA,
        Privileges.CREATE_TABLE);
    createTable(r1, SCHEMA_P2, "unregister_schema");
    p2.unregisterTable(CAT, SCHEMA_P2, "unregister_schema"); // schema OWNER + USE_CATALOG
    createTable(r1, SCHEMA, "unregister_table");
    r1.unregisterTable(CAT, SCHEMA, "unregister_table"); // table OWNER + both usage grants
    assertThat(r1.tableExists(CAT, SCHEMA, "unregister_table")).isFalse();

    // ===== renameTable (RENAME_TABLE = DELETE_TABLE on the source + create in the schema) =====
    // Rename needs BOTH the right to drop the source name and to create the new name: metastore
    // owner alone is not enough, and create rights without delete rights on the source are not
    // either. Source schema == destination schema (a cross-namespace rename is rejected).
    createTable(p1, SCHEMA, "tbl_rn"); // owned by principal-1
    assertDenied(() -> admin.renameTable(CAT, SCHEMA, "tbl_rn", SCHEMA, "tbl_rn_x")); // metastore
    // regular-1 can create in SCHEMA but cannot drop the source table principal-1 owns -> deny.
    assertDenied(() -> r1.renameTable(CAT, SCHEMA, "tbl_rn", SCHEMA, "tbl_rn_x"));
    p1.renameTable(CAT, SCHEMA, "tbl_rn", SCHEMA, "tbl_rn_p1"); // catalog OWNER -> allowed
    // regular-1 owns what it creates (drop right) and holds CREATE_TABLE (create right) -> allowed.
    createTable(r1, SCHEMA, "tbl_rn_r1", tmpLocation("tbl_rn_r1"));
    r1.renameTable(CAT, SCHEMA, "tbl_rn_r1", SCHEMA, "tbl_rn_r1b");
    // A rename with no source table fails fast as a 400 during authorization (the source-schema
    // extractor rejects it), not a 404 from resolving a null schema.
    assertIcebergApiException(() -> p1.renameTableRaw(CAT, "{}"), 400);

    // ===== updateNamespaceProperties (UPDATE_SCHEMA): catalog OWNER, or USE_CATALOG + schema
    // OWNER; metastore owner alone is not sufficient =====
    p1.createNamespace(CAT, "sch_props"); // owned by principal-1 (catalog owner)
    assertDenied(
        () -> admin.updateNamespaceProperties(CAT, "sch_props", propsUpdate())); // metastore
    assertDenied(
        () -> r1.updateNamespaceProperties(CAT, "sch_props", propsUpdate())); // USE_CATALOG only
    p1.updateNamespaceProperties(CAT, "sch_props", propsUpdate()); // catalog OWNER -> allowed
    p2.createNamespace(CAT, "sch_props_p2"); // owned by principal-2
    p2.updateNamespaceProperties(CAT, "sch_props_p2", propsUpdate()); // schema OWNER + USE_CATALOG

    // ===== dropNamespace (DELETE_SCHEMA): same gate as updateNamespaceProperties =====
    assertDenied(() -> admin.dropNamespace(CAT, "sch_props")); // metastore owner alone -> deny
    assertDenied(() -> r1.dropNamespace(CAT, "sch_props")); // USE_CATALOG only, not owner -> deny
    p1.dropNamespace(CAT, "sch_props"); // catalog OWNER -> allowed
    p2.dropNamespace(CAT, "sch_props_p2"); // schema OWNER + catalog USE_CATALOG -> allowed
  }

  // --- helpers -------------------------------------------------------------------------------

  /** A minimal property update payload for the namespace-properties authorization cases. */
  private static UpdateNamespacePropertiesRequest propsUpdate() {
    return UpdateNamespacePropertiesRequest.builder().update("test-key", "test-value").build();
  }

  private IcebergRestClient icebergClientFor(String userEmail) {
    return new IcebergRestClient(createTestUserServerConfig(userEmail));
  }

  private static void assertMetadataOnly(LoadTableResponse response) {
    assertThat(response.tableMetadata()).isNotNull();
    assertThat(response.tableMetadata().schema().columns()).isNotEmpty();
    assertThat(response.config()).isEmpty();
  }

  @SneakyThrows
  private void revokePermissions(
      String principal, SecurableType type, String name, Privilege privilege) {
    grantsApi.update(
        type,
        name,
        new UpdatePermissions()
            .changes(
                List.of(
                    new PermissionsChange()
                        .principal(principal)
                        .add(List.of())
                        .remove(List.of(privilege)))));
  }

  /**
   * A namespace's {@code location} is its schema's storage root, so it needs what UC REST {@code
   * createSchema} needs for a {@code storage_root}: {@code CREATE_MANAGED_STORAGE} (or OWNER) on
   * the external location holding it.
   */
  @Test
  @SneakyThrows
  public void createNamespaceLocationNeedsManagedStorageOnItsExternalLocation() {
    createCommonTestUsers();
    setupCommonCatalogAndSchema(CAT, SCHEMA); // principal-1 owns CAT
    IcebergRestClient p1 = icebergClientFor(PRINCIPAL_1);
    String location = testDirectoryRoot.resolve("namespace_storage").toUri().toString();
    // Not under any external location -> deny, even for the catalog owner.
    assertDenied(() -> p1.createNamespace(CAT, namespaceAt("ns_located", location)));
    createExternalLocationWithCredential("namespace_cred", "namespace_storage", location);
    // Under an external location, but without CREATE_MANAGED_STORAGE on it -> deny.
    assertDenied(() -> p1.createNamespace(CAT, namespaceAt("ns_located", location)));
    grantPermissions(
        PRINCIPAL_1,
        SecurableType.EXTERNAL_LOCATION,
        "namespace_storage",
        Privileges.CREATE_MANAGED_STORAGE);

    String storageRoot = NormalizedURL.from(location).toString();
    Map<String, String> expected =
        Map.of("location", storageRoot, "comment", "namespace comment", "purpose", "demo");
    assertThat(p1.createNamespace(CAT, namespaceAt("ns_located", location)).properties())
        .isEqualTo(expected);
    assertThat(p1.loadNamespace(CAT, "ns_located").properties()).isEqualTo(expected);
    // The location and comment are the schema's own fields, not plain properties.
    var schema = new SchemasApi(adminApiClient).getSchema(CAT + ".ns_located", false);
    assertThat(schema.getStorageRoot()).isEqualTo(storageRoot);
    assertThat(schema.getStorageLocation()).startsWith(storageRoot + "/__unitystorage/schemas/");
    assertThat(schema.getComment()).isEqualTo("namespace comment");
    assertThat(schema.getProperties()).isEqualTo(Map.of("purpose", "demo"));

    // As with UC REST createSchema, a location inside an existing table is refused, although the
    // external location holding it grants CREATE_MANAGED_STORAGE.
    // principal-1 owns CAT and SCHEMA; the metastore admin can't create tables in them.
    grantPermissions(
        PRINCIPAL_1,
        SecurableType.EXTERNAL_LOCATION,
        "namespace_storage",
        Privileges.CREATE_EXTERNAL_TABLE);
    String tableLocation = location + "/ext_table";
    createExternalTable(
        new TablesApi(TestUtils.createApiClient(createTestUserServerConfig(PRINCIPAL_1))),
        CAT,
        SCHEMA,
        "ext_table",
        tableLocation);
    assertDenied(() -> p1.createNamespace(CAT, namespaceAt("ns_in_table", tableLocation)));
    // A sibling of the table under the same external location is allowed, so the denial above
    // comes from the table.
    String siblingLocation = location + "/beside_table";
    assertThat(
            p1.createNamespace(CAT, namespaceAt("ns_beside_table", siblingLocation)).properties())
        .containsEntry("location", NormalizedURL.from(siblingLocation).toString());
  }

  private static CreateNamespaceRequest namespaceAt(String name, String location) {
    return CreateNamespaceRequest.builder()
        .withNamespace(Namespace.of(name))
        .setProperties(
            new HashMap<>(
                Map.of("location", location, "comment", "namespace comment", "purpose", "demo")))
        .build();
  }

  /**
   * Asserts an authorization denial: 403 whose Iceberg error carries the "Access denied" reason.
   */
  private static void assertDenied(Executable call) {
    assertIcebergApiException(call, 403, "Access denied");
  }

  /**
   * Creates a native managed Iceberg table as {@code owner} (no location, so {@code #table_type} is
   * MANAGED). The common fixture case: managed vs external is irrelevant to the read/drop
   * authorization the fixtures exercise.
   */
  @SneakyThrows
  private void createTable(IcebergRestClient owner, String schema, String name) {
    createTable(owner, schema, name, null);
  }

  /**
   * Creates a native Iceberg table (as {@code owner}) at {@code location}: {@code null} = managed
   * table; a path = external table there (use {@link #tmpLocation} for a fresh unregistered path).
   */
  @SneakyThrows
  private void createTable(IcebergRestClient owner, String schema, String name, String location) {
    owner.createTable(CAT, schema, tableRequest(name, location));
  }

  /** Stages a create (managed when {@code location} is null) and returns the staged metadata. */
  private TableMetadata stageCreate(
      IcebergRestClient owner, String schema, String name, String location) {
    return stageCreateResponse(owner, schema, name, location).tableMetadata();
  }

  /** Stages a create (managed when {@code location} is null) and returns the whole response. */
  @SneakyThrows
  private LoadTableResponse stageCreateResponse(
      IcebergRestClient owner, String schema, String name, String location) {
    CreateTableRequest.Builder builder =
        CreateTableRequest.builder()
            .withName(name)
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
            .stageCreate();
    if (location != null) {
      builder.withLocation(location);
    }
    return owner.createTable(CAT, schema, builder.build());
  }

  /**
   * A create commit (assert-create requirement) rebuilding {@code staged}, as Iceberg clients do.
   */
  private static UpdateTableRequest commitCreate(TableMetadata staged) {
    return new UpdateTableRequest(
        List.of(new UpdateRequirement.AssertTableDoesNotExist()),
        List.of(
            new MetadataUpdate.AssignUUID(staged.uuid()),
            new MetadataUpdate.UpgradeFormatVersion(staged.formatVersion()),
            new MetadataUpdate.AddSchema(staged.schema()),
            new MetadataUpdate.SetCurrentSchema(-1),
            new MetadataUpdate.AddPartitionSpec(staged.spec()),
            new MetadataUpdate.SetDefaultPartitionSpec(-1),
            new MetadataUpdate.AddSortOrder(staged.sortOrder()),
            new MetadataUpdate.SetDefaultSortOrder(-1),
            new MetadataUpdate.SetLocation(staged.location()),
            new MetadataUpdate.SetProperties(Map.of("staged", "true"))));
  }

  /** A regular (non-create) commit that sets a property and a location. */
  private static UpdateTableRequest commitSettingLocation(String location) {
    return new UpdateTableRequest(
        List.of(),
        List.of(
            new MetadataUpdate.SetProperties(Map.of("k", "v")),
            new MetadataUpdate.SetLocation(location)));
  }

  /** A staged-create commit (assert-create) targeting {@code location}; for the deny cases. */
  private static UpdateTableRequest createCommitAt(String location) {
    return new UpdateTableRequest(
        List.of(new UpdateRequirement.AssertTableDoesNotExist()),
        List.of(new MetadataUpdate.SetLocation(location)));
  }

  /** A regular (non-create) commit that only sets a property. */
  private static UpdateTableRequest setProperty() {
    return new UpdateTableRequest(
        List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));
  }

  @SneakyThrows
  private static List<String> namespaces(IcebergRestClient client) {
    return client.listNamespaces(CAT).namespaces().stream()
        .map(namespace -> namespace.level(0))
        .collect(Collectors.toList());
  }

  @SneakyThrows
  private static List<String> tables(IcebergRestClient client, String schema) {
    return client.listTables(CAT, schema).identifiers().stream()
        .map(TableIdentifier::name)
        .collect(Collectors.toList());
  }

  /** The whole listing, read one namespace per page by following the token to the end. */
  @SneakyThrows
  private static List<String> pagedNamespaces(IcebergRestClient client) {
    List<String> names = new ArrayList<>();
    String pageToken = "";
    do {
      ListNamespacesResponse page = client.listNamespaces(CAT, pageToken, 1);
      page.namespaces().forEach(namespace -> names.add(namespace.level(0)));
      pageToken = page.nextPageToken();
    } while (pageToken != null);
    return names;
  }

  /** The whole listing, read one table per page by following the token to the end. */
  @SneakyThrows
  private static List<String> pagedTables(IcebergRestClient client, String schema) {
    List<String> names = new ArrayList<>();
    String pageToken = "";
    do {
      ListTablesResponse page = client.listTables(CAT, schema, pageToken, 1);
      page.identifiers().forEach(identifier -> names.add(identifier.name()));
      pageToken = page.nextPageToken();
    } while (pageToken != null);
    return names;
  }

  /** A minimal valid scan-metrics report for the given table (its single field is {@code id}). */
  private static ReportMetricsRequest scanReport(String tableName) {
    return ReportMetricsRequest.of(
        ImmutableScanReport.builder()
            .tableName(tableName)
            .schemaId(0)
            .addProjectedFieldIds(1)
            .addProjectedFieldNames("id")
            .snapshotId(1L)
            .filter(Expressions.alwaysTrue())
            .scanMetrics(ScanMetricsResult.fromScanMetrics(ScanMetrics.noop()))
            .build());
  }

  private static CreateTableRequest tableRequest(String name, String location) {
    CreateTableRequest.Builder builder =
        CreateTableRequest.builder()
            .withName(name)
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    if (location != null) {
      builder.withLocation(location);
    }
    return builder.build();
  }

  private String tmpLocation(String name) {
    return testDirectoryRoot
        .resolve("ac_tables")
        .resolve(name + "_" + UUID.randomUUID())
        .toUri()
        .toString();
  }

  /** The refresh endpoint an external staged create hands out, relative to the catalog URI. */
  private static String externalStagedCredentialsEndpoint(
      String namespace, String table, String location) {
    return "v1/catalogs/%s/namespaces/%s/tables/%s/staged-credentials?location=%s"
        .formatted(
            CAT,
            RESTUtil.encodeString(namespace),
            RESTUtil.encodeString(table),
            RESTUtil.encodeString(NormalizedURL.from(location).toString()));
  }
}
