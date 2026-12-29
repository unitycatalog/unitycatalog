package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.auth.AuthToken;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.api.ExternalLocationsApi;
import io.unitycatalog.client.model.AwsIamRoleRequest;
import io.unitycatalog.client.model.CatalogInfo;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.SchemaInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.service.iceberg.IcebergObjectMapper;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRefType;
import org.apache.iceberg.SnapshotsTable;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.exceptions.UnprocessableEntityException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.metrics.CommitMetrics;
import org.apache.iceberg.metrics.CommitMetricsResult;
import org.apache.iceberg.metrics.ImmutableCommitReport;
import org.apache.iceberg.metrics.ImmutableScanReport;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.metrics.ScanMetricsResult;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequestParser;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.UpdateNamespacePropertiesResponse;
import org.apache.iceberg.types.Types;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

public class IcebergRestCatalogTest extends BaseServerTest {

  private static final String ICEBERG_BASE_PATH = "/api/2.1/unity-catalog/iceberg";
  private static final String TEST_BASE_PREFIX = "/v1/catalogs/" + TestUtils.CATALOG_NAME;
  private static final String TEST_BASE_NON_PREFIX = "/v1";
  private static final int PAGE_SIZE = PagedListingHelper.DEFAULT_PAGE_SIZE;

  @TempDir private Path icebergTableLocation;
  // Outside testDirectoryRoot, the only local root configured by default.
  @TempDir private Path outsideLocalRoots;
  @TempDir private Path managedStorageRoot;

  protected CatalogOperations catalogOperations;
  protected SchemaOperations schemaOperations;
  protected TableOperations tableOperations;
  private WebClient client;
  // Typed client for the standard REST calls, so CRUD tests read as catalog operations rather than
  // hand-built HTTP. Tests that assert HTTP-level behavior (status/headers, invalid input, unrouted
  // paths) keep using the raw {@code client} below.
  private IcebergRestClient icebergClient;

  @BeforeEach
  public void setUp() {
    super.setUp();
    String uri = serverConfig.getServerUrl() + ICEBERG_BASE_PATH;
    String token = serverConfig.getAuthToken();
    catalogOperations = new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
    schemaOperations = new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
    tableOperations = new SdkTableOperations(TestUtils.createApiClient(serverConfig));
    client = WebClient.builder(uri).auth(AuthToken.ofOAuth2(token)).build();
    icebergClient = new IcebergRestClient(serverConfig);
    cleanUp();
  }

  protected void cleanUp() {
    try {
      if (catalogOperations.getCatalog(TestUtils.CATALOG_NAME) != null) {
        catalogOperations.deleteCatalog(TestUtils.CATALOG_NAME, Optional.of(true));
      }
    } catch (Exception e) {
      // Ignore
    }
  }

  @Test
  public void testConfig() throws ApiException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));

    // successful test of getting client config with prefix when passing in warehouse param
    AggregatedHttpResponse resp =
        client.get("/v1/config?warehouse=" + TestUtils.CATALOG_NAME).aggregate().join();
    assertThat(resp.contentUtf8())
        .isEqualTo(
            "{\"defaults\":{},\"overrides\":{\"prefix\":\"catalogs/"
                + TestUtils.CATALOG_NAME
                + "\"}"
                + ",\"endpoints\":["
                + "\"GET /v1/{prefix}/namespaces\","
                + "\"GET /v1/{prefix}/namespaces/{namespace}\","
                + "\"HEAD /v1/{prefix}/namespaces/{namespace}\""
                + ",\"HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials\","
                + "\"GET /v1/{prefix}/namespaces/{namespace}/views/{view}\","
                + "\"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics\","
                + "\"GET /v1/{prefix}/namespaces/{namespace}/tables\","
                + "\"POST /v1/{prefix}/namespaces\","
                + "\"DELETE /v1/{prefix}/namespaces/{namespace}\","
                + "\"POST /v1/{prefix}/namespaces/{namespace}/properties\","
                + "\"POST /v1/{prefix}/namespaces/{namespace}/tables\","
                + "\"POST /v1/{prefix}/namespaces/{namespace}/register\","
                + "\"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                + "\"DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                + "\"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister\","
                + "\"POST /v1/{prefix}/tables/rename\""
                + "]}");

    // not setting warehouse param should result in 400 BadRequestException
    resp = client.get("/v1/config").aggregate().join();
    assertErrorType(resp, 400, BadRequestException.class);
    ErrorResponse errorResponse = ErrorResponseParser.fromJson(resp.contentUtf8());
    assertThat(errorResponse.type()).isEqualTo(BadRequestException.class.getSimpleName());

    // A warehouse that does not exist is a 404, which is what the client reads as no such
    // warehouse. Answering 200 would hand back a prefix whose every request fails instead.
    resp = client.get("/v1/config?warehouse=noSuchCatalog").aggregate().join();
    assertThat(resp.status().code()).isEqualTo(404);
    assertThat(ErrorResponseParser.fromJson(resp.contentUtf8()).message())
        .contains("noSuchCatalog");
  }

  @Test
  public void testNamespaceExists() throws ApiException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));

    // The REST spec answers this HEAD with 204 and no content. Served by the GET route it answered
    // 200 and described the body of the namespace response, which a HEAD must not carry.
    AggregatedHttpResponse resp =
        client.head(TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME).aggregate().join();
    assertThat(resp.status().code()).isEqualTo(204);
    assertThat(resp.contentUtf8()).isEmpty();
    assertThat(resp.headers().contentLength()).isLessThanOrEqualTo(0);

    // A namespace that does not exist is a 404, which is what the client reads as "no such
    // namespace" without a body to parse.
    resp = client.head(TEST_BASE_PREFIX + "/namespaces/noSuchSchema").aggregate().join();
    assertThat(resp.status().code()).isEqualTo(404);
  }

  @Test
  public void testNamespaces() throws ApiException, IOException {
    CreateCatalog createCatalog =
        new CreateCatalog()
            .name(TestUtils.CATALOG_NAME)
            .comment(TestUtils.COMMENT)
            .properties(TestUtils.PROPERTIES);
    CatalogInfo catalogInfo = catalogOperations.createCatalog(createCatalog);
    assertThat(catalogInfo.getName()).isEqualTo(createCatalog.getName());
    assertThat(catalogInfo.getComment()).isEqualTo(createCatalog.getComment());
    assertThat(catalogInfo.getProperties()).isEqualTo(createCatalog.getProperties());

    CreateSchema createSchema =
        new CreateSchema()
            .catalogName(TestUtils.CATALOG_NAME)
            .name(TestUtils.SCHEMA_NAME)
            .properties(TestUtils.PROPERTIES);
    SchemaInfo schemaInfo = schemaOperations.createSchema(createSchema);
    assertThat(schemaInfo.getName()).isEqualTo(createSchema.getName());
    assertThat(schemaInfo.getCatalogName()).isEqualTo(createSchema.getCatalogName());
    assertThat(schemaInfo.getFullName()).isEqualTo(TestUtils.SCHEMA_FULL_NAME);
    assertThat(schemaInfo.getProperties()).isEqualTo(createSchema.getProperties());
    // GetNamespace
    {
      AggregatedHttpResponse resp =
          client.get(TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME).aggregate().join();
      assertThat(resp.status().code()).isEqualTo(200);
      assertThat(
              IcebergObjectMapper.mapper()
                  .readValue(resp.contentUtf8(), GetNamespaceResponse.class))
          .asString()
          .isEqualTo(
              GetNamespaceResponse.builder()
                  .withNamespace(Namespace.of(TestUtils.SCHEMA_NAME))
                  .setProperties(TestUtils.PROPERTIES)
                  .build()
                  .toString());

      // A schema Unity Catalog doesn't have is a namespace Iceberg doesn't have. The type matters:
      // Iceberg's client reads it to tell a missing namespace from a missing table.
      assertErrorType(
          client.get(TEST_BASE_PREFIX + "/namespaces/noSuchSchema").aggregate().join(),
          404,
          NoSuchNamespaceException.class);

      // A name Unity Catalog rejects as invalid, such as one containing a period, is a bad request
      // rather than a missing namespace.
      assertErrorType(
          client.get(TEST_BASE_PREFIX + "/namespaces/nested.namespace").aggregate().join(),
          400,
          BadRequestException.class);

      // Iceberg clients join nested namespace levels with %1F. It is not rewritten to a period, so
      // the name matches no schema and the namespace is reported missing.
      assertErrorType(
          client.get(TEST_BASE_PREFIX + "/namespaces/nested%1Fnamespace").aggregate().join(),
          404,
          NoSuchNamespaceException.class);

      // non-prefixed URL should result in 404
      resp =
          client
              .get(TEST_BASE_NON_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME)
              .aggregate()
              .join();
      assertThat(resp.status().code()).isEqualTo(404);
    }

    // ListNamespaces
    {
      AggregatedHttpResponse resp = client.get(TEST_BASE_PREFIX + "/namespaces").aggregate().join();
      assertThat(resp.status().code()).isEqualTo(200);
      assertThat(
              IcebergObjectMapper.mapper()
                  .readValue(resp.contentUtf8(), ListNamespacesResponse.class))
          .asString()
          .isEqualTo(
              ListNamespacesResponse.builder()
                  .add(Namespace.of(TestUtils.SCHEMA_NAME))
                  .build()
                  .toString());

      // Listing under a catalog Unity Catalog doesn't have is a missing namespace too.
      assertErrorType(
          client.get("/v1/catalogs/noSuchCatalog/namespaces").aggregate().join(),
          404,
          NoSuchNamespaceException.class);

      // non-prefixed URL should result in 404
      resp = client.get(TEST_BASE_NON_PREFIX + "/namespaces").aggregate().join();
      assertThat(resp.status().code()).isEqualTo(404);
    }

    // DropNamespace
    {
      String namespacePath = TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME;

      // A namespace that still holds a table cannot be dropped, and the spec answers that with 409
      // rather than the failed precondition the repository reports.
      createTable(TestUtils.TABLE_NAME);
      AggregatedHttpResponse resp = client.delete(namespacePath).aggregate().join();
      assertThat(resp.status().code()).isEqualTo(409);
      assertThat(ErrorResponseParser.fromJson(resp.contentUtf8()).type())
          .isEqualTo(NamespaceNotEmptyException.class.getSimpleName());

      // Once it is empty the drop answers 204 with no content, and the namespace is gone.
      tableOperations.deleteTable(TestUtils.TABLE_FULL_NAME);
      resp = client.delete(namespacePath).aggregate().join();
      assertThat(resp.status().code()).isEqualTo(204);
      assertThat(resp.contentUtf8()).isEmpty();
      assertThat(client.get(namespacePath).aggregate().join().status().code()).isEqualTo(404);

      // Dropping a namespace that is not there is a 404.
      resp = client.delete(namespacePath).aggregate().join();
      assertThat(resp.status().code()).isEqualTo(404);
    }
  }

  /**
   * Two property updates both survive: one that removed a property and is still uncommitted, and
   * one that sets another property and waits for it.
   */
  @Test
  public void concurrentNamespacePropertyUpdatesBothSurvive() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    UUID schemaId =
        UUID.fromString(
            schemaOperations
                .createSchema(
                    new CreateSchema()
                        .catalogName(TestUtils.CATALOG_NAME)
                        .name(TestUtils.SCHEMA_NAME)
                        .properties(Map.of("a", "1", "b", "2")))
                .getSchemaId());

    runBlockedByHeldWrite(
        held -> {
          // Like an update in flight: it holds the schema row and has removed property "b".
          setColumn(held, SchemaInfoDAO.class, schemaId, "updatedBy", "held");
          held.createMutationQuery(
                  "delete from PropertyDAO p where p.entityId = :id and p.key = 'b'")
              .setParameter("id", schemaId)
              .executeUpdate();
        },
        () ->
            icebergClient.updateNamespaceProperties(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                UpdateNamespacePropertiesRequest.builder().update("c", "3").build()));

    assertThat(
            icebergClient.loadNamespace(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME).properties())
        .containsEntry("a", "1")
        .containsEntry("c", "3")
        .doesNotContainKey("b");
  }

  /**
   * The Iceberg drop and rename check the table's format on the row they lock: a drop or rename
   * that waits for a write that leaves the row non-Iceberg is rejected and the table is intact.
   */
  @Test
  public void dropAndRenameCheckTheFormatOfTheLockedRow() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    for (String table : List.of("dropped", "renamed")) {
      icebergClient.createTable(
          TestUtils.CATALOG_NAME,
          TestUtils.SCHEMA_NAME,
          CreateTableRequest.builder()
              .withName(table)
              .withSchema(schema)
              .withLocation(Files.createTempDirectory(testDirectoryRoot, table).toUri().toString())
              .build());
      String fullName = TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + table;
      UUID tableId = UUID.fromString(tableOperations.getTable(fullName).getTableId());
      Callable<Void> operation =
          () -> {
            if (table.equals("dropped")) {
              icebergClient.dropTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, table);
            } else {
              icebergClient.renameTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  table,
                  TestUtils.SCHEMA_NAME,
                  "other");
            }
            return null;
          };

      TestUtils.assertIcebergApiException(
          () ->
              runBlockedByHeldWrite(
                  held ->
                      setColumn(
                          held,
                          TableInfoDAO.class,
                          tableId,
                          "dataSourceFormat",
                          DataSourceFormat.DELTA.getValue()),
                  operation),
          400,
          "was not created through the Iceberg REST catalog");
      assertThat(tableOperations.getTable(fullName).getTableId()).isEqualTo(tableId.toString());
    }
  }

  @Test
  public void testTable() throws ApiException, IOException {
    CreateCatalog createCatalog =
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT);
    catalogOperations.createCatalog(createCatalog);
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    ColumnInfo columnInfo1 =
        new ColumnInfo()
            .name("as_int")
            .typeText("INTEGER")
            .typeJson(
                "{\"name\":\"as_int\",\"type\":\"integer\"," + "\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.INT)
            .typePrecision(10)
            .typeScale(0)
            .position(0)
            .comment("Integer column")
            .nullable(true);
    ColumnInfo columnInfo2 =
        new ColumnInfo()
            .name("as_string")
            .typeText("VARCHAR(255)")
            .typeJson(
                "{\"name\":\"as_string\",\"type\":\"string\","
                    + "\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.STRING)
            .position(1)
            .comment("String column")
            .nullable(true);
    CreateTable createTableRequest =
        new CreateTable()
            .name(TestUtils.TABLE_NAME)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(List.of(columnInfo1, columnInfo2))
            .comment(TestUtils.COMMENT)
            // Placeholder external location; the DAO url is repointed at the temp table root below.
            .storageLocation(testDirectoryRoot.resolve("staging").toString())
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.DELTA);
    TableInfo tableInfo = tableOperations.createTable(createTableRequest);

    // Uniform table doesn't exist at this point
    assertThat(
            icebergClient.tableExists(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME))
        .isFalse();
    assertErrorType(
        () ->
            icebergClient.loadTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
        404,
        NoSuchTableException.class);

    // Register UniForm-derived Iceberg metadata for the table. The fixture's baked table root is
    // rewritten onto a hermetic temp directory and the metadata file is written under it, modeling
    // a real UniForm table whose persisted metadata pointer lives inside the table location that
    // the REST load path validates.
    Path tableRoot = testDirectoryRoot.resolve("uniform_iceberg_table");
    NormalizedURL tableLocation = NormalizedURL.from(tableRoot.toUri());
    Path metadataFile = tableRoot.resolve("metadata/v1.metadata.json");
    Files.createDirectories(metadataFile.getParent());
    try (InputStream fixture =
        Objects.requireNonNull(this.getClass().getResourceAsStream("/iceberg.metadata.json"))) {
      String fixtureJson =
          new String(fixture.readAllBytes(), StandardCharsets.UTF_8)
              .replace("file:/tmp/uniform_iceberg_table", tableLocation.toString());
      Files.writeString(metadataFile, fixtureJson);
    }
    String metadataLocation = metadataFile.toUri().toString();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction tx = session.beginTransaction();
      TableInfoDAO tableInfoDAO = TableInfoDAO.builder().build();
      assertThat(tableInfo.getTableId()).isNotNull();
      session.load(tableInfoDAO, UUID.fromString(tableInfo.getTableId()));
      tableInfoDAO.setUrl(tableLocation.toString());
      tableInfoDAO.setIcebergMetadataLocation(metadataLocation);
      session.merge(tableInfoDAO);
      tx.commit();
    }

    // Now the uniform table exists, which the REST spec reports as 204 with no content
    {
      AggregatedHttpResponse resp =
          client
              .head(
                  TEST_BASE_PREFIX
                      + "/namespaces/"
                      + TestUtils.SCHEMA_NAME
                      + "/tables/"
                      + TestUtils.TABLE_NAME)
              .aggregate()
              .join();
      assertThat(resp.status().code()).isEqualTo(204);
      assertThat(resp.contentUtf8()).isEmpty();
    }
    // metadata is valid metadata content and metadata location matches
    {
      LoadTableResponse loadTableResponse =
          icebergClient.loadTable(
              TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
      assertThat(loadTableResponse.tableMetadata().metadataFileLocation())
          .isEqualTo(metadataFile.toString());

      // non-prefixed URL should result in 404
      AggregatedHttpResponse resp =
          client
              .get(
                  TEST_BASE_NON_PREFIX
                      + "/namespaces/"
                      + TestUtils.SCHEMA_NAME
                      + "/tables/"
                      + TestUtils.TABLE_NAME)
              .aggregate()
              .join();
      assertThat(resp.status().code()).isEqualTo(404);
    }

    // List uniform tables
    {
      ListTablesResponse listResponse =
          icebergClient.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME);
      assertThat(listResponse.identifiers())
          .containsExactly(TableIdentifier.of(TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME));

      // non-prefixed URL should result in 404
      AggregatedHttpResponse resp =
          client
              .get(TEST_BASE_NON_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/tables")
              .aggregate()
              .join();
      assertThat(resp.status().code()).isEqualTo(404);
    }

    // UniForm-derived Iceberg metadata is read-only: commits and drops through the Iceberg REST
    // catalog must be rejected.
    {
      UpdateTableRequest commitRequest =
          new UpdateTableRequest(
              List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("foo", "bar"))));
      assertErrorType(
          () ->
              icebergClient.updateTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  TestUtils.TABLE_NAME,
                  commitRequest),
          400,
          BadRequestException.class);
      String fullName =
          TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + TestUtils.TABLE_NAME;
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.dropTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
          400,
          BadRequestException.class,
          "Table " + fullName + " was not created through the Iceberg REST catalog; drop it");
      // The format check runs before the no-op and the name-conflict branches, so renaming to the
      // table's own name and to an existing table's name are rejected the same way.
      createTable("taken");
      for (String newName : List.of("renamed", TestUtils.TABLE_NAME, "taken")) {
        TestUtils.assertIcebergApiException(
            () ->
                icebergClient.renameTable(
                    TestUtils.CATALOG_NAME,
                    TestUtils.SCHEMA_NAME,
                    TestUtils.TABLE_NAME,
                    TestUtils.SCHEMA_NAME,
                    newName),
            400,
            BadRequestException.class,
            "Table " + fullName + " was not created through the Iceberg REST catalog; rename it");
      }
      assertThat(tableOperations.getTable(fullName).getTableId()).isEqualTo(tableInfo.getTableId());
    }

    // Credentials must never be scoped by a conflicting location in the metadata payload. Repoint
    // the persisted location away from the metadata's table root and the load must be rejected
    // rather than vend credentials for a mismatched location.
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction tx = session.beginTransaction();
      TableInfoDAO conflicting =
          session.get(TableInfoDAO.class, UUID.fromString(tableInfo.getTableId()));
      assertThat(conflicting).isNotNull();
      conflicting.setUrl(icebergTableLocation.resolve("other_table").toString());
      tx.commit();
    }
    ApiException conflict =
        assertThrows(
            ApiException.class,
            () ->
                icebergClient.loadTable(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME));
    assertThat(conflict.getCode()).isEqualTo(400);
    ErrorResponse conflictError = ErrorResponseParser.fromJson(conflict.getResponseBody());
    assertThat(conflictError.type()).isEqualTo(BadRequestException.class.getSimpleName());
    assertThat(conflictError.message()).contains("persisted table location");
  }

  @Test
  public void testIcebergTableWriteLifecycle() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));

    // Create the namespace through the Iceberg REST catalog
    {
      CreateNamespaceRequest request =
          CreateNamespaceRequest.builder()
              .withNamespace(Namespace.of(TestUtils.SCHEMA_NAME))
              .setProperties(TestUtils.PROPERTIES)
              .build();
      CreateNamespaceResponse createNamespaceResponse =
          icebergClient.createNamespace(TestUtils.CATALOG_NAME, request);
      assertThat(createNamespaceResponse.namespace())
          .isEqualTo(Namespace.of(TestUtils.SCHEMA_NAME));

      // creating it again is a conflict
      assertErrorType(
          () -> icebergClient.createNamespace(TestUtils.CATALOG_NAME, request),
          409,
          AlreadyExistsException.class);
    }

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));
    String location =
        Files.createTempDirectory(testDirectoryRoot, "iceberg-rest-table").toUri().toString();

    // Staged creation is stateless: it returns metadata without a metadata-location and
    // registers nothing, so the direct create below still succeeds.
    {
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .withLocation(location)
              .stageCreate()
              .build();
      LoadTableResponse loadTableResponse =
          icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, request);
      assertThat(loadTableResponse.tableMetadata().metadataFileLocation()).isNull();
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.loadTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
          404);
    }

    // Create the table
    String initialMetadataLocation;
    {
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .withLocation(location)
              .setProperty("created-by", "iceberg-rest-test")
              .build();
      LoadTableResponse loadTableResponse =
          icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, request);
      initialMetadataLocation = loadTableResponse.tableMetadata().metadataFileLocation();
      assertThat(initialMetadataLocation).contains("/metadata/00000-");
      assertThat(loadTableResponse.tableMetadata().schema().columns()).hasSize(2);
      assertThat(loadTableResponse.tableMetadata().properties())
          .containsEntry("created-by", "iceberg-rest-test");
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        TableInfoDAO tableInfoDAO = getTableByName(session, TestUtils.TABLE_NAME);
        assertThat(tableInfoDAO.getIcebergMetadataLocation())
            .isEqualTo(NormalizedURL.from(initialMetadataLocation).toString());
      }

      // creating it again is a conflict
      assertErrorType(
          () -> icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, request),
          409,
          AlreadyExistsException.class);
    }

    // The table is registered in UC as a native Iceberg table with converted columns
    {
      TableInfo tableInfo = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
      assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.ICEBERG);
      assertThat(tableInfo.getTableType()).isEqualTo(TableType.EXTERNAL);
      assertThat(tableInfo.getColumns())
          .extracting(ColumnInfo::getName)
          .containsExactly("id", "data");
      assertThat(tableInfo.getProperties()).containsEntry("created-by", "iceberg-rest-test");
    }

    // The table is loadable and listable through the Iceberg REST catalog
    String tableUuid;
    {
      assertThat(
              icebergClient.tableExists(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME))
          .isTrue();

      LoadTableResponse loadTableResponse =
          icebergClient.loadTable(
              TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
      assertThat(loadTableResponse.tableMetadata().metadataFileLocation())
          .isEqualTo(initialMetadataLocation);
      tableUuid = loadTableResponse.tableMetadata().uuid();

      ListTablesResponse listTablesResponse =
          icebergClient.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME);
      assertThat(listTablesResponse.identifiers())
          .containsExactly(TableIdentifier.of(TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME));
    }

    // Commit an update against the table
    {
      Schema updatedSchema =
          new Schema(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "data", Types.StringType.get()),
              Types.NestedField.optional(3, "category", Types.StringType.get()));
      UpdateTableRequest request =
          new UpdateTableRequest(
              List.of(new UpdateRequirement.AssertTableUUID(tableUuid)),
              List.of(
                  new MetadataUpdate.AddSchema(updatedSchema),
                  new MetadataUpdate.SetCurrentSchema(-1),
                  new MetadataUpdate.SetProperties(Map.of("foo", "bar"))));
      LoadTableResponse loadTableResponse =
          icebergClient.updateTable(
              TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, request);
      assertThat(loadTableResponse.tableMetadata().metadataFileLocation())
          .contains("/metadata/00001-");
      assertThat(loadTableResponse.tableMetadata().properties()).containsEntry("foo", "bar");
      assertThat(loadTableResponse.tableMetadata().schema().columns())
          .extracting(Types.NestedField::name)
          .containsExactly("id", "data", "category");

      TableInfo tableInfo = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
      assertThat(tableInfo.getColumns())
          .extracting(ColumnInfo::getName)
          .containsExactly("id", "data", "category");
      assertThat(tableInfo.getProperties()).containsEntry("foo", "bar");

      // the new metadata location is what loadTable now returns
      LoadTableResponse reloaded =
          icebergClient.loadTable(
              TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
      assertThat(reloaded.tableMetadata().metadataFileLocation())
          .isEqualTo(loadTableResponse.tableMetadata().metadataFileLocation());
      assertThat(reloaded.tableMetadata().properties()).containsEntry("foo", "bar");
    }

    // A commit whose requirements no longer hold fails with CommitFailedException
    {
      UpdateTableRequest request =
          new UpdateTableRequest(
              List.of(new UpdateRequirement.AssertTableUUID(UUID.randomUUID().toString())),
              List.of(new MetadataUpdate.SetProperties(Map.of("should", "fail"))));
      assertErrorType(
          () ->
              icebergClient.updateTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, request),
          409,
          CommitFailedException.class);
    }

    // Rename the table, and rename it back so the steps below still find it
    {
      icebergClient.renameTable(
          TestUtils.CATALOG_NAME,
          TestUtils.SCHEMA_NAME,
          TestUtils.TABLE_NAME,
          TestUtils.SCHEMA_NAME,
          "renamed");

      // The table answers under its new name and no longer under the old one.
      assertThat(
              icebergClient.tableExists(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "renamed"))
          .isTrue();
      assertThat(
              icebergClient.tableExists(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME))
          .isFalse();
      assertThat(
              icebergClient.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME).identifiers())
          .containsExactly(TableIdentifier.of(Namespace.of(TestUtils.SCHEMA_NAME), "renamed"));

      // A source that is not there is a 404, and a destination that is taken is a 409.
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.renameTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  TestUtils.TABLE_NAME,
                  TestUtils.SCHEMA_NAME,
                  "other"),
          404);
      createTable("taken");
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.renameTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  "renamed",
                  TestUtils.SCHEMA_NAME,
                  "taken"),
          409);

      // Unity Catalog cannot move a table between namespaces, and says so rather than half-doing
      // it.
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.renameTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "renamed", "other_ns", "moved"),
          501);

      // A request without a source or a destination is a bad request, not a server error. The 5-arg
      // rename can't express an empty body, so send the raw JSON through the client's raw path.
      TestUtils.assertIcebergApiException(
          () -> icebergClient.renameTableRaw(TestUtils.CATALOG_NAME, "{}"), 400);

      icebergClient.renameTable(
          TestUtils.CATALOG_NAME,
          TestUtils.SCHEMA_NAME,
          "renamed",
          TestUtils.SCHEMA_NAME,
          TestUtils.TABLE_NAME);
    }

    // Drop the table
    {
      icebergClient.dropTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
      assertThat(
              icebergClient.tableExists(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME))
          .isFalse();
      assertErrorType(
          () ->
              icebergClient.loadTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
          404,
          NoSuchTableException.class);
      // The drop and rename of the table that is no longer there name it in full.
      String droppedName =
          TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + TestUtils.TABLE_NAME;
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.dropTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
          404,
          NoSuchTableException.class,
          "Table not found: " + droppedName);
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.renameTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  TestUtils.TABLE_NAME,
                  TestUtils.SCHEMA_NAME,
                  "other"),
          404,
          NoSuchTableException.class,
          "Table not found: " + droppedName);
    }

    // A create request without a location gets a server-assigned managed location
    {
      CreateTableRequest request =
          CreateTableRequest.builder().withName("managed_iceberg_table").withSchema(schema).build();
      LoadTableResponse loadTableResponse =
          icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, request);
      assertThat(loadTableResponse.tableMetadata().location()).contains("/tables/");
      assertThat(loadTableResponse.tableMetadata().metadataFileLocation())
          .contains("/metadata/00000-");

      TableInfo tableInfo =
          tableOperations.getTable(
              TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".managed_iceberg_table");
      assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.ICEBERG);
      assertThat(tableInfo.getTableType()).isEqualTo(TableType.MANAGED);
      assertThat(tableInfo.getStorageLocation())
          .isEqualTo(loadTableResponse.tableMetadata().location());

      icebergClient.dropTable(
          TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "managed_iceberg_table");
    }
  }

  @Test
  public void testUnregisterManagedIcebergTablePreservesFiles() throws Exception {
    createCatalogAndNamespace();
    LoadTableResponse created = createManagedIcebergTable("unregister");
    LoadTableResponse committed =
        icebergClient.updateTable(
            TestUtils.CATALOG_NAME,
            TestUtils.SCHEMA_NAME,
            "unregister",
            new UpdateTableRequest(
                List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("last", "commit")))));
    UUID id =
        UUID.fromString(
            tableOperations
                .getTable(TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".unregister")
                .getTableId());
    Path location = Path.of(URI.create(created.tableMetadata().location()));
    Files.createDirectories(location.resolve("data"));
    Path data = Files.writeString(location.resolve("data/part-00000.parquet"), "table data");
    Path metadata = Path.of(NormalizedURL.from(committed.metadataLocation()).toUri());
    byte[] metadataBytes = Files.readAllBytes(metadata);

    LoadTableResponse unregistered =
        icebergClient.unregisterTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "unregister");

    assertThat(NormalizedURL.from(unregistered.metadataLocation()))
        .isEqualTo(NormalizedURL.from(committed.metadataLocation()));
    assertThat(unregistered.tableMetadata().properties()).containsEntry("last", "commit");
    assertThat(unregistered.config()).isEmpty();
    assertThat(Files.readAllBytes(metadata)).isEqualTo(metadataBytes);
    assertThat(Path.of(NormalizedURL.from(created.metadataLocation()).toUri())).exists();
    assertThat(Files.readString(data)).isEqualTo("table data");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(TableInfoDAO.class, id)).isNull();
      assertThat(session.get(StorageCleanupTaskDAO.class, id)).isNull();
      assertThat(
              session
                  .createQuery(
                      "select count(*) from ColumnInfoDAO where table.id = :id", Long.class)
                  .setParameter("id", id)
                  .getSingleResult())
          .isZero();
      assertThat(
              session
                  .createQuery("select count(*) from PropertyDAO where entityId = :id", Long.class)
                  .setParameter("id", id)
                  .getSingleResult())
          .isZero();
    }
    assertThat(
            icebergClient.tableExists(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "unregister"))
        .isFalse();
    assertErrorType(
        () ->
            icebergClient.unregisterTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "unregister"),
        404,
        NoSuchTableException.class);
    assertErrorType(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                "unregister",
                new UpdateTableRequest(
                    List.of(),
                    List.of(new MetadataUpdate.SetProperties(Map.of("after", "unregister"))))),
        404,
        NoSuchTableException.class);

    createManagedIcebergTable("drop");
    UUID dropId =
        UUID.fromString(
            tableOperations
                .getTable(TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".drop")
                .getTableId());
    icebergClient.dropTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "drop");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(StorageCleanupTaskDAO.class, dropId)).isNotNull();
    }
  }

  @Test
  public void testUnregisterRejectsExternalAndUniformTables() throws Exception {
    createUniformIcebergTable();
    assertUnregisterRejected(TestUtils.TABLE_NAME);
    icebergClient.createTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder()
            .withName("external")
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
            .withLocation(testDirectoryRoot.resolve("external").toUri().toString())
            .build());
    assertUnregisterRejected("external");
  }

  private void assertUnregisterRejected(String name) throws Exception {
    String fullName = TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + name;
    TestUtils.assertIcebergApiException(
        () -> icebergClient.unregisterTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, name),
        400,
        "Only managed Iceberg tables can be unregistered: " + fullName);
    assertThat(tableOperations.getTable(fullName)).isNotNull();
  }

  @Test
  public void testUnregisterKeepsTableWhenMetadataCannotBeRead() throws Exception {
    createCatalogAndNamespace();
    LoadTableResponse created = createManagedIcebergTable("unreadable");
    Path metadata = Path.of(NormalizedURL.from(created.metadataLocation()).toUri());
    Files.writeString(metadata, "invalid metadata");

    assertErrorType(
        () ->
            icebergClient.unregisterTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "unreadable"),
        500,
        RuntimeIOException.class);

    TableInfo table =
        tableOperations.getTable(
            TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".unreadable");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(StorageCleanupTaskDAO.class, UUID.fromString(table.getTableId())))
          .isNull();
    }
    assertThat(metadata).hasContent("invalid metadata");

    Files.delete(metadata);
    ApiException failure =
        assertThrows(
            ApiException.class,
            () ->
                icebergClient.unregisterTable(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "unreadable"));
    assertThat(failure.getCode()).isEqualTo(500);
    ErrorResponse error = ErrorResponseParser.fromJson(failure.getResponseBody());
    assertThat(error.type()).isEqualTo(ServiceFailureException.class.getSimpleName());
    assertThat(error.message()).isEqualTo("Could not read this table");
    assertThat(
            tableOperations
                .getTable(TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".unreadable")
                .getTableId())
        .isEqualTo(table.getTableId());
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(StorageCleanupTaskDAO.class, UUID.fromString(table.getTableId())))
          .isNull();
    }
  }

  private LoadTableResponse createManagedIcebergTable(String name) throws ApiException {
    return icebergClient.createTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder()
            .withName(name)
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
            .build());
  }

  @Test
  public void testDropTableAcceptsCapitalizedPurgeRequested() throws Exception {
    createCatalogAndNamespace();
    String tablesPath = TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/tables";

    // Armeria converts a Boolean parameter through a fixed table of true|TRUE|1 and false|FALSE|0,
    // so "True" and "False" -- what pyiceberg sends for a Python bool -- used to be a 400.
    // All of these drop the table: purging is not implemented, so the value itself is not acted on.
    List<String> spellings =
        List.of("true", "false", "True", "False", "TRUE", "FALSE", "tRuE", "1", "0", "");
    for (int i = 0; i < spellings.size(); i++) {
      String spelling = spellings.get(i);
      // A fresh table per spelling, named by position so a mixed-case spelling does not also
      // exercise mixed-case table names.
      String name = "purge_" + i;
      createIcebergTable(tablesPath, name);
      String tablePath = tablesPath + "/" + name;
      AggregatedHttpResponse resp =
          client.delete(tablePath + "?purgeRequested=" + spelling).aggregate().join();
      assertThat(resp.status().code()).as("purgeRequested=%s", spelling).isEqualTo(204);
      assertThat(client.get(tablePath).aggregate().join().status().code())
          .as("loading the table dropped with purgeRequested=%s", spelling)
          .isEqualTo(404);
    }

    // Omitting the parameter stays valid.
    createIcebergTable(tablesPath, "purge_omitted");
    assertThat(client.delete(tablesPath + "/purge_omitted").aggregate().join().status().code())
        .isEqualTo(204);
  }

  @Test
  public void testDropTableRejectsNonBooleanPurgeRequested() throws Exception {
    createCatalogAndNamespace();
    String tablesPath = TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/tables";

    // A value that is not a boolean is refused rather than silently ignored, and the table it named
    // is left in place.
    List<String> rejectedValues = List.of("yes", "purge", "2");
    for (int i = 0; i < rejectedValues.size(); i++) {
      String rejected = rejectedValues.get(i);
      String name = "purge_bad_" + i;
      createIcebergTable(tablesPath, name);
      String tablePath = tablesPath + "/" + name;
      AggregatedHttpResponse resp =
          client.delete(tablePath + "?purgeRequested=" + rejected).aggregate().join();
      assertThat(resp.status().code()).as("purgeRequested=%s", rejected).isEqualTo(400);
      ErrorResponse error = ErrorResponseParser.fromJson(resp.contentUtf8());
      assertThat(error.type()).isEqualTo(BadRequestException.class.getSimpleName());
      assertThat(error.message())
          .isEqualTo("Invalid purgeRequested: " + rejected + ". It must be true or false.");
      assertThat(client.get(tablePath).aggregate().join().status().code())
          .as("loading the table after purgeRequested=%s was refused", rejected)
          .isEqualTo(200);
    }
  }

  private void createCatalogAndNamespace() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    postJson(
        TEST_BASE_PREFIX + "/namespaces",
        IcebergObjectMapper.mapper()
            .writeValueAsString(
                CreateNamespaceRequest.builder()
                    .withNamespace(Namespace.of(TestUtils.SCHEMA_NAME))
                    .build()));
  }

  private void createIcebergTable(String tablesPath, String name) throws IOException {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    AggregatedHttpResponse resp =
        postJson(
            tablesPath,
            IcebergObjectMapper.mapper()
                .writeValueAsString(
                    CreateTableRequest.builder().withName(name).withSchema(schema).build()));
    assertThat(resp.status().code()).as("creating %s", name).isEqualTo(200);
  }

  @Test
  public void testExternalStagedCreateLocationAndReplayedCommit() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    SchemaInfo schemaInfo =
        schemaOperations.createSchema(
            new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    Path root = Files.createTempDirectory(testDirectoryRoot, "iceberg-rest-location-limit");
    String longest =
        locationOfLength(
            NormalizedURL.from(root.toUri()).toString(), Constants.MAX_STORAGE_LOCATION_LENGTH);
    String tooLong = longest + "x";
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName(TestUtils.TABLE_NAME)
                    .withSchema(schema)
                    .withLocation(tooLong)
                    .stageCreate()
                    .build()),
        400,
        BadRequestException.class,
        "Storage location is too long");
    assertThat(Paths.get(URI.create(tooLong))).doesNotExist();

    // A staged create and its renewal hand out access to the location, so both are refused at an
    // uncommitted staging table stored outside __unitystorage, as older servers stored them.
    String olderStaging = NormalizedURL.from(root.resolve("older_staging").toUri()).toString();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction tx = session.beginTransaction();
      StagingTableDAO stagingTable =
          StagingTableDAO.builder()
              .id(UUID.randomUUID())
              .schemaId(UUID.fromString(schemaInfo.getSchemaId()))
              .name("older")
              .stagingLocation(olderStaging)
              .build();
      stagingTable.setDefaultFields();
      session.persist(stagingTable);
      tx.commit();
    }
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName("older")
                    .withSchema(schema)
                    .withLocation(olderStaging)
                    .stageCreate()
                    .build()),
        403);
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.refreshCredentials(
                externalStagedCredentialsEndpoint(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "older", olderStaging)),
        403);

    TableMetadata staged =
        icebergClient
            .createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName(TestUtils.TABLE_NAME)
                    .withSchema(schema)
                    .withLocation(longest)
                    .stageCreate()
                    .build())
            .tableMetadata();
    assertThat(staged.location()).isEqualTo(longest);
    assertThat(Paths.get(URI.create(longest))).isDirectory();

    // Until the commit the table is not registered, so renewal uses the staged location.
    String refresh =
        externalStagedCredentialsEndpoint(
            TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, longest);
    assertThat(icebergClient.refreshCredentials(refresh).credentials()).isEmpty();

    // A staged create committed at a location the create rejects writes no metadata there.
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                TestUtils.TABLE_NAME,
                new UpdateTableRequest(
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
                        new MetadataUpdate.SetLocation(tooLong)))),
        400,
        BadRequestException.class,
        "Storage location is too long");
    assertThat(Paths.get(URI.create(tooLong))).doesNotExist();

    UpdateTableRequest commit = stagedCreateCommit(schema, longest);
    icebergClient.updateTable(
        TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, commit);
    // The commit registers the name, so the staged refresh endpoint stops renewing.
    assertErrorType(
        () -> icebergClient.refreshCredentials(refresh), 409, AlreadyExistsException.class);
    // A replayed commit reports the name conflict before the location check, which the table's
    // own location would otherwise fail.
    assertErrorType(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, commit),
        409,
        CommitFailedException.class);
    // Another table at the same location is still rejected.
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                "other",
                stagedCreateCommit(schema, longest)),
        400,
        BadRequestException.class,
        "overlaps");
  }

  /** A location under {@code base} that has {@code length} characters, in short path segments. */
  private static String locationOfLength(String base, int length) {
    StringBuilder location = new StringBuilder(base);
    while (location.length() < length) {
      int remaining = length - location.length();
      // Each segment is "/" and up to 200 characters, and never leaves 1 character for the next.
      int segment = remaining <= 201 ? remaining - 1 : remaining == 202 ? 199 : 200;
      location.append('/').append("d".repeat(segment));
    }
    return location.toString();
  }

  @Test
  public void testStagedCreateAndCommit() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));

    // Stage the create (no location -> server-assigned managed location). No permanent table is
    // registered.
    TableMetadata staged;
    UUID stagingTableId;
    {
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .stageCreate()
              .build();
      staged =
          icebergClient
              .createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, request)
              .tableMetadata();
      assertThat(staged.metadataFileLocation()).isNull();
      assertThat(staged.location()).contains("/tables/");

      StagingTableDAO stagingTable = getStagingTableByLocation(staged.location());
      assertThat(stagingTable).isNotNull();
      assertThat(stagingTable.isStageCommitted()).isFalse();
      stagingTableId = stagingTable.getId();
      // Until the commit, the staged create renews its access by the staging row.
      icebergClient.refreshCredentials(stagingTableCredentialsEndpoint(stagingTableId));

      // the staged table is not yet a permanent UC table, so it is not loadable or listable
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.loadTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
          404);
    }

    // Commit the staged create: assert-create requirement + updates rebuilding the metadata
    {
      UpdateTableRequest request =
          new UpdateTableRequest(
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
      LoadTableResponse loadTableResponse =
          icebergClient.updateTable(
              TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, request);
      assertThat(loadTableResponse.tableMetadata().metadataFileLocation())
          .contains("/metadata/00000-");
      assertThat(loadTableResponse.tableMetadata().uuid()).isEqualTo(staged.uuid());
      assertThat(loadTableResponse.tableMetadata().properties()).containsEntry("staged", "true");

      // the table is now registered in UC as a managed Iceberg table and loadable
      TableInfo tableInfo = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
      assertThat(tableInfo.getDataSourceFormat()).isEqualTo(DataSourceFormat.ICEBERG);
      assertThat(tableInfo.getTableType()).isEqualTo(TableType.MANAGED);
      assertThat(tableInfo.getTableId()).isEqualTo(stagingTableId.toString());
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        assertThat(session.get(StagingTableDAO.class, stagingTableId).isStageCommitted()).isTrue();
      }
      assertThat(
              icebergClient
                  .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)
                  .tableMetadata()
                  .uuid())
          .isEqualTo(staged.uuid());

      // replaying the create commit loses the race: 409 CommitFailedException
      assertErrorType(
          () ->
              icebergClient.updateTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, request),
          409,
          CommitFailedException.class);

      // The commit ends renewal by the staging row; the table's own endpoint takes over.
      assertErrorType(
          () -> icebergClient.refreshCredentials(stagingTableCredentialsEndpoint(stagingTableId)),
          404,
          NoSuchTableException.class);
    }

    // staging a create for an existing table is a conflict
    {
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .stageCreate()
              .build();
      assertErrorType(
          () -> icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, request),
          409,
          AlreadyExistsException.class);
    }

    // Dropping the table leaves the committed staging row behind; it still renews nothing.
    icebergClient.dropTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertErrorType(
        () -> icebergClient.refreshCredentials(stagingTableCredentialsEndpoint(stagingTableId)),
        404,
        NoSuchTableException.class);
  }

  private static String stagingTableCredentialsEndpoint(UUID stagingTableId) {
    return "v1/staging-tables/%s/credentials".formatted(stagingTableId);
  }

  private static String externalStagedCredentialsEndpoint(
      String catalog, String namespace, String table, String location) {
    return "v1/catalogs/%s/namespaces/%s/tables/%s/staged-credentials?location=%s"
        .formatted(
            catalog,
            RESTUtil.encodeString(namespace),
            RESTUtil.encodeString(table),
            RESTUtil.encodeString(location));
  }

  @Test
  public void testStagedCreateCommittedAsAnotherTableIsRejected() throws ApiException, IOException {
    createCatalogAndNamespace();
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME2));
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableMetadata staged =
        icebergClient
            .createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName(TestUtils.TABLE_NAME)
                    .withSchema(schema)
                    .stageCreate()
                    .build())
            .tableMetadata();
    UpdateTableRequest commit =
        new UpdateTableRequest(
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
                new MetadataUpdate.SetLocation(staged.location())));

    // A commit under another schema or name is rejected and leaves no table.
    assertStagedCommitRejected(
        TestUtils.SCHEMA_NAME2, TestUtils.TABLE_NAME, commit, staged.location());
    assertStagedCommitRejected(TestUtils.SCHEMA_NAME, "other_table", commit, staged.location());

    // A legacy staging row without a schema id is rejected the same way, not with a 500.
    StagingTableDAO stagingTable = getStagingTableByLocation(staged.location());
    assertThat(stagingTable.getSchemaId()).isNotNull();
    setStagingTableSchemaId(stagingTable.getId(), null);
    try {
      assertStagedCommitRejected(
          TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, commit, staged.location());
    } finally {
      setStagingTableSchemaId(stagingTable.getId(), stagingTable.getSchemaId());
    }

    // The staging table can still be committed as the table it was staged for.
    assertThat(
            icebergClient
                .updateTable(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, commit)
                .tableMetadata()
                .uuid())
        .isEqualTo(staged.uuid());
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    // Managed tables live outside every local root: the location check is for external tables.
    tableStorageRoot = getManagedStorageCloudPath(managedStorageRoot);
    serverProperties.setProperty(Property.TABLE_STORAGE_ROOT.getKey(), tableStorageRoot);
  }

  @Test
  public void testLocalExternalTableAtALocationThatIsNotAPlainPathIsRejected() throws Exception {
    createCatalogAndNamespace();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    String root = NormalizedURL.from(testDirectoryRoot.toUri()).toString();
    for (String location :
        List.of(root + "/a%00b", root + "/a%2Fb", root + "/a/%2e%2e/b", root + "/t?x=1")) {
      CreateTableRequest create =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .withLocation(location)
              .build();
      for (Executable call :
          List.<Executable>of(
              () ->
                  icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, create),
              () ->
                  icebergClient.updateTable(
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      TestUtils.TABLE_NAME,
                      stagedCreateCommit(schema, location)))) {
        assertErrorType(call, 400, BadRequestException.class);
        TestUtils.assertIcebergApiException(call, 400, "Unsupported local path");
      }
    }
    assertThat(testDirectoryRoot.resolve("a")).doesNotExist();
    assertThat(testDirectoryRoot.resolve("b")).doesNotExist();
  }

  /** A staged-create commit for an external table at {@code location}. */
  private static UpdateTableRequest stagedCreateCommit(Schema schema, String location) {
    return new UpdateTableRequest(
        List.of(new UpdateRequirement.AssertTableDoesNotExist()),
        List.of(
            new MetadataUpdate.AssignUUID(UUID.randomUUID().toString()),
            new MetadataUpdate.UpgradeFormatVersion(2),
            new MetadataUpdate.AddSchema(schema),
            new MetadataUpdate.SetCurrentSchema(-1),
            new MetadataUpdate.AddPartitionSpec(PartitionSpec.unpartitioned()),
            new MetadataUpdate.SetDefaultPartitionSpec(-1),
            new MetadataUpdate.AddSortOrder(SortOrder.unsorted()),
            new MetadataUpdate.SetDefaultSortOrder(-1),
            new MetadataUpdate.SetLocation(location)));
  }

  @Test
  public void testLocalExternalTableNotUnderARootIsRejected() throws ApiException, IOException {
    // testDirectoryRoot is the only local root configured by default.
    createCatalogAndNamespace();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    String root = NormalizedURL.from(testDirectoryRoot.toUri()).toString();
    for (String location :
        List.of(
            NormalizedURL.from(outsideLocalRoots.resolve("t").toUri()).toString(),
            root,
            root + "-sibling/t")) {
      CreateTableRequest stagedCreate =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .withLocation(location)
              .stageCreate()
              .build();
      CreateTableRequest create =
          CreateTableRequest.builder()
              .withName(TestUtils.TABLE_NAME)
              .withSchema(schema)
              .withLocation(location)
              .build();
      for (Executable call :
          List.<Executable>of(
              () ->
                  icebergClient.createTable(
                      TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, stagedCreate),
              () ->
                  icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, create),
              () ->
                  icebergClient.updateTable(
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      TestUtils.TABLE_NAME,
                      stagedCreateCommit(schema, location)))) {
        assertErrorType(call, 403, ForbiddenException.class);
        TestUtils.assertIcebergApiException(call, 403, Property.EXTERNAL_LOCAL_ROOTS.getKey());
      }
    }
    // Rejected before the server created any directory.
    assertThat(outsideLocalRoots.resolve("t")).doesNotExist();
    assertThat(testDirectoryRoot.resolve("metadata")).doesNotExist();
    assertThat(testDirectoryRoot.resolveSibling(testDirectoryRoot.getFileName() + "-sibling"))
        .doesNotExist();
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.loadTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
        404);
  }

  @Test
  public void testLocalExternalTableUnderAnExternalLocationOutsideTheRoots() throws Exception {
    // The external location is outside every local root, so only it can allow the location.
    createCatalogAndNamespace();
    Path registered = outsideLocalRoots.resolve("registered");
    createLocalExternalLocation(NormalizedURL.from(registered.toUri()).toString());
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    icebergClient.createTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder()
            .withName("registered")
            .withSchema(schema)
            .withLocation(NormalizedURL.from(registered.resolve("t").toUri()).toString())
            .build());
    assertThat(registered.resolve("t").resolve("metadata")).isDirectory();

    // A sibling of the external location is under neither it nor a root.
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName("unregistered")
                    .withSchema(schema)
                    .withLocation(
                        NormalizedURL.from(outsideLocalRoots.resolve("unregistered").toUri())
                            .toString())
                    .build()),
        403,
        Property.EXTERNAL_LOCAL_ROOTS.getKey());
    assertThat(outsideLocalRoots.resolve("unregistered")).doesNotExist();
  }

  @Test
  public void testLocalExternalTableUnderAnExternalLocationRegisteredWithAnEscapeIsRejected()
      throws Exception {
    createCatalogAndNamespace();
    String root = NormalizedURL.from(testDirectoryRoot.toUri()).toString();
    // "%2D" is an escaped "-": the external location's directory is <root>/el-x, under a root.
    createLocalExternalLocation(root + "/el%2Dx");
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    // Spelled as registered: the escape is not needed, so the location is rejected.
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName("escaped")
                    .withSchema(schema)
                    .withLocation(root + "/el%2Dx/t")
                    .build()),
        400,
        "unneeded escapes");
    // Spelled canonically: authorization matched no external location by string, so it checked no
    // privilege on el%2Dx. Denied, although a root covers the location.
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName("unescaped")
                    .withSchema(schema)
                    .withLocation(root + "/el-x/u")
                    .build()),
        403,
        "el%2Dx");
    assertThat(testDirectoryRoot.resolve("el-x")).doesNotExist();
  }

  /** Registers an external location at {@code url} with a placeholder storage credential. */
  private void createLocalExternalLocation(String url) throws ApiException {
    ApiClient apiClient = TestUtils.createApiClient(serverConfig);
    new CredentialsApi(apiClient)
        .createCredential(
            new CreateCredentialRequest()
                .name("local_cred")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("fake_arn")));
    new ExternalLocationsApi(apiClient)
        .createExternalLocation(
            new CreateExternalLocation().name("local_el").url(url).credentialName("local_cred"));
  }

  @Test
  public void testStagedCreateCommitAtAnEscapedManagedLocationIsRejected()
      throws ApiException, IOException {
    createCatalogAndNamespace();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableMetadata staged =
        icebergClient
            .createTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                CreateTableRequest.builder()
                    .withName(TestUtils.TABLE_NAME)
                    .withSchema(schema)
                    .stageCreate()
                    .build())
            .tableMetadata();
    // "%5F" decodes to "_", so this names the staging location without its managed marker.
    String escapedStagingLocation =
        staged.location().replace(Constants.MANAGED_STORAGE_PREFIX, "%5F%5Funitystorage");

    // Classified as external, and rejected for its unneeded escapes.
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                TestUtils.TABLE_NAME,
                stagedCreateCommit(schema, escapedStagingLocation)),
        400,
        "unneeded escapes");
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.loadTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME),
        404);
  }

  @Test
  public void testCommitThroughALinkedMetadataDirectoryIsRejected()
      throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    Path table = Files.createTempDirectory(testDirectoryRoot, "iceberg-linked-table");
    Path outside = Files.createTempDirectory(testDirectoryRoot, "iceberg-link-target");
    icebergClient.createTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder()
            .withName(TestUtils.TABLE_NAME)
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
            .withLocation(table.toUri().toString())
            .build());

    // A client sharing the file system swaps the metadata directory for a link to a directory
    // holding the same files, so following the link would read and commit successfully.
    Path metadata = table.resolve("metadata");
    try (var files = Files.list(metadata)) {
      for (Path file : files.toList()) {
        Files.copy(file, outside.resolve(file.getFileName()));
      }
    }
    Files.move(metadata, table.resolve("metadata.moved"));
    Files.createSymbolicLink(metadata, outside);
    long filesBefore;
    try (var files = Files.list(outside)) {
      filesBefore = files.count();
    }

    UpdateTableRequest commit =
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));
    TestUtils.assertIcebergApiException(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, commit),
        403,
        "goes through a symbolic link");
    try (var files = Files.list(outside)) {
      assertThat(files.count()).isEqualTo(filesBefore);
    }
  }

  @Test
  public void testConcurrentCommitsSerializeWithCompareAndSwap()
      throws ApiException, IOException, InterruptedException, ExecutionException, TimeoutException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));

    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    String location =
        Files.createTempDirectory(testDirectoryRoot, "iceberg-rest-concurrent").toUri().toString();

    // Create the table; its current-schema-id is 0.
    CreateTableRequest createRequest =
        CreateTableRequest.builder()
            .withName(TestUtils.TABLE_NAME)
            .withSchema(schema)
            .withLocation(location)
            .build();
    LoadTableResponse created =
        icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, createRequest);
    assertThat(created.tableMetadata().metadataFileLocation()).contains("/metadata/00000-");

    // Fire N commits at once. Each asserts the original current-schema-id (0) and bumps the schema
    // to a new id, so the commits are mutually exclusive: only the first to land can both satisfy
    // its requirement and win the metadata-location compare-and-swap in
    // TableRepository#commitIcebergTable. A loser fails either because it raced and lost
    // the CAS, or because it read post-winner state where assert-current-schema-id no longer holds;
    // both surface as 409 CommitFailedException. The CyclicBarrier releases the threads together to
    // exercise the CAS path when timing allows, but the outcome is deterministic either way.
    int concurrency = 8;
    Schema bumpedSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "added", Types.StringType.get()));
    CyclicBarrier barrier = new CyclicBarrier(concurrency);
    ExecutorService pool = Executors.newFixedThreadPool(concurrency);
    List<Future<Integer>> futures = new ArrayList<>();
    for (int i = 0; i < concurrency; i++) {
      futures.add(
          pool.submit(
              () -> {
                UpdateTableRequest request =
                    new UpdateTableRequest(
                        List.of(new UpdateRequirement.AssertCurrentSchemaID(0)),
                        List.of(
                            new MetadataUpdate.AddSchema(bumpedSchema),
                            new MetadataUpdate.SetCurrentSchema(-1)));
                barrier.await();
                // The typed client throws on a non-2xx; map it back to the HTTP status so the
                // win/lose bookkeeping below stays status-based.
                try {
                  icebergClient.updateTable(
                      TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, request);
                  return 200;
                } catch (ApiException e) {
                  return e.getCode();
                }
              }));
    }

    int successes = 0;
    int conflicts = 0;
    for (Future<Integer> future : futures) {
      int code = future.get(30, TimeUnit.SECONDS);
      // A commit either wins (200) or loses cleanly (409 CommitFailedException); any other status
      // would mean the contention surfaced as a server error.
      assertThat(code).isIn(200, 409);
      if (code == 200) {
        successes++;
      } else {
        conflicts++;
      }
    }
    pool.shutdown();
    assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();

    // Exactly one commit wins and the rest lose cleanly: no lost updates, no double-applies.
    assertThat(successes).isEqualTo(1);
    assertThat(conflicts).isEqualTo(concurrency - 1);

    // The single winner advanced the table to version 1 with the bumped schema; losers left no
    // trace (their metadata files were rolled back), so the table is loadable and consistent.
    LoadTableResponse loaded =
        icebergClient.loadTable(
            TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertThat(loaded.tableMetadata().metadataFileLocation()).contains("/metadata/00001-");
    assertThat(loaded.tableMetadata().schema().columns()).hasSize(2);
  }

  @Test
  public void testCommitWithAStaleSnapshotIsRetriedAfterAConflict() throws Exception {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    String location =
        Files.createTempDirectory(testDirectoryRoot, "iceberg-rest-stale").toUri().toString();
    icebergClient.createTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        CreateTableRequest.builder()
            .withName(TestUtils.TABLE_NAME)
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
            .withLocation(location)
            .build());
    commitToBranch("main", TestUtils.icebergAppendSnapshot(location, 1, null, 1), null);

    // Two writers read the table at snapshot 1. The first appends snapshot 2 to main; the second
    // then adds a snapshot built from what it read to a new branch, reusing sequence number 2.
    commitToBranch("main", TestUtils.icebergAppendSnapshot(location, 2, 1L, 2), 1L);
    String committed =
        icebergClient
            .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)
            .tableMetadata()
            .metadataFileLocation();
    TestUtils.assertIcebergApiException(
        () -> commitToBranch("audit", TestUtils.icebergAppendSnapshot(location, 3, 1L, 2), null),
        409,
        CommitFailedException.class,
        "Validation failed, please retry: ");
    assertThat(
            icebergClient
                .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)
                .tableMetadata()
                .metadataFileLocation())
        .isEqualTo(committed);

    // Which is what an Iceberg client retries on: rebuilt from the refreshed table, it lands.
    commitToBranch("audit", TestUtils.icebergAppendSnapshot(location, 3, 1L, 3), null);
    TableMetadata retried =
        icebergClient
            .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)
            .tableMetadata();
    assertThat(retried.ref("audit").snapshotId()).isEqualTo(3L);
    assertThat(retried.currentSnapshot().snapshotId()).isEqualTo(2L);
  }

  /**
   * Commits {@code snapshot} to {@code branch} as an Iceberg client commits an append, requiring
   * the branch to still point at {@code expectedSnapshotId}.
   */
  private void commitToBranch(String branch, Snapshot snapshot, Long expectedSnapshotId)
      throws ApiException {
    icebergClient.updateTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        TestUtils.TABLE_NAME,
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertRefSnapshotID(branch, expectedSnapshotId)),
            List.of(
                new MetadataUpdate.AddSnapshot(snapshot),
                new MetadataUpdate.SetSnapshotRef(
                    branch, snapshot.snapshotId(), SnapshotRefType.BRANCH, null, null, null))));
  }

  @Test
  public void testCommitsDeleteMetadataFilesDroppedFromTheMetadataLog()
      throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    Path tableDirectory =
        Files.createTempDirectory(testDirectoryRoot, "iceberg-rest-metadata-cleanup");
    CreateTableRequest createRequest =
        CreateTableRequest.builder()
            .withName(TestUtils.TABLE_NAME)
            .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
            .withLocation(tableDirectory.toUri().toString())
            .setProperties(
                new HashMap<>(
                    Map.of(
                        TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
                        TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1")))
            .build();
    icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, createRequest);

    for (String value : List.of("1", "2", "3")) {
      icebergClient.updateTable(
          TestUtils.CATALOG_NAME,
          TestUtils.SCHEMA_NAME,
          TestUtils.TABLE_NAME,
          new UpdateTableRequest(
              List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("k", value)))));
    }

    // The current metadata file and the one the log keeps remain; versions 0 and 1 are deleted.
    try (Stream<Path> metadataFiles = Files.list(tableDirectory.resolve("metadata"))) {
      assertThat(
              metadataFiles
                  .map(file -> file.getFileName().toString().substring(0, 6))
                  .sorted()
                  .toList())
          .containsExactly("00002-", "00003-");
    }
  }

  @Test
  public void testLoadCredentials() throws Exception {
    createUniformIcebergTable();
    // The route is served: a table UC serves as Iceberg answers 200 with the spec's response. This
    // table is local, so it vends nothing -- an empty list, not a credential with an empty config,
    // which Iceberg's own Credential type rejects.
    assertThat(
            icebergClient
                .loadCredentials(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)
                .credentials())
        .isEmpty();

    // A table UC knows about but does not serve as an Iceberg table is a 404, as it is for
    // loadTable, and so is one that does not exist. Both are table-level errors rather than the
    // generic 404 an unrouted path answers, which is how a client can tell this endpoint is served.
    createTable("plainTable");
    assertErrorType(
        () ->
            icebergClient.loadCredentials(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "plainTable"),
        404,
        NoSuchTableException.class);
    assertErrorType(
        () ->
            icebergClient.loadCredentials(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "noSuchTable"),
        404,
        NoSuchTableException.class);
  }

  @Test
  public void testTableRoutesReportAMissingNamespaceAsAMissingTable() throws Exception {
    createUniformIcebergTable();
    // One level below the table is the shape an Iceberg metadata table takes on the wire:
    // schema.table.snapshots arrives as namespace "schema<0x1F>table", table "snapshots". That
    // namespace does not exist, and the routes addressed to one table answer as the spec says
    // they do, with NoSuchTableException rather than NoSuchNamespaceException.
    String nestedNamespace = TestUtils.SCHEMA_NAME + "%1F" + TestUtils.TABLE_NAME;
    TestUtils.assertIcebergApiException(
        () -> icebergClient.loadTable(TestUtils.CATALOG_NAME, nestedNamespace, "snapshots"),
        404,
        NoSuchTableException.class,
        "Table does not exist: "
            + TestUtils.SCHEMA_NAME
            + "."
            + TestUtils.TABLE_NAME
            + ".snapshots");
    assertErrorType(
        () -> icebergClient.loadCredentials(TestUtils.CATALOG_NAME, nestedNamespace, "snapshots"),
        404,
        NoSuchTableException.class);
    assertErrorType(
        () -> icebergClient.dropTable(TestUtils.CATALOG_NAME, nestedNamespace, "snapshots"),
        404,
        NoSuchTableException.class);
    assertErrorType(
        () ->
            icebergClient.updateTable(
                TestUtils.CATALOG_NAME,
                nestedNamespace,
                "snapshots",
                new UpdateTableRequest(
                    List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("foo", "bar"))))),
        404,
        NoSuchTableException.class);
    assertErrorType(
        () ->
            icebergClient.reportMetrics(
                TestUtils.CATALOG_NAME, nestedNamespace, "snapshots", scanReport()),
        404,
        NoSuchTableException.class);
    // The routes addressed to the namespace still report a missing namespace as one.
    assertErrorType(
        () -> icebergClient.listTables(TestUtils.CATALOG_NAME, nestedNamespace),
        404,
        NoSuchNamespaceException.class);
    assertErrorType(
        () ->
            icebergClient.createTable(
                TestUtils.CATALOG_NAME,
                nestedNamespace,
                CreateTableRequest.builder()
                    .withName("snapshots")
                    .withSchema(
                        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
                    .build()),
        404,
        NoSuchNamespaceException.class);

    // Which is what lets Iceberg's own client resolve the identifier as a metadata table.
    try (RESTCatalog restCatalog = new RESTCatalog()) {
      restCatalog.initialize(
          "uc",
          Map.of(
              CatalogProperties.URI,
              serverConfig.getServerUrl() + ICEBERG_BASE_PATH,
              CatalogProperties.WAREHOUSE_LOCATION,
              TestUtils.CATALOG_NAME,
              OAuth2Properties.TOKEN,
              serverConfig.getAuthToken()));
      Table snapshots =
          restCatalog.loadTable(
              TableIdentifier.of(TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, "snapshots"));
      assertThat(snapshots).isInstanceOf(SnapshotsTable.class);
    }
  }

  @Test
  public void testReportMetrics() throws Exception {
    createUniformIcebergTable();

    // Per the REST spec, a report is acknowledged with 204 No Content.
    icebergClient.reportMetrics(
        TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, scanReport());
    icebergClient.reportMetrics(
        TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, commitReport());

    // A body that isn't a metrics report is rejected rather than silently accepted. Iceberg's own
    // parser raises IllegalArgumentException for it, whose name means nothing to a client. The
    // typed client can't send a non-report body, so this stays a raw probe.
    String metricsPath =
        TEST_BASE_PREFIX
            + "/namespaces/"
            + TestUtils.SCHEMA_NAME
            + "/tables/"
            + TestUtils.TABLE_NAME
            + "/metrics";
    assertErrorType(postJson(metricsPath, "{\"foo\":\"bar\"}"), 400, BadRequestException.class);

    // A table UC knows about but doesn't serve as an Iceberg table is a 404, like loadTable.
    createTable("plainTable");
    assertErrorType(
        () ->
            icebergClient.reportMetrics(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "plainTable", scanReport()),
        404,
        NoSuchTableException.class);

    // A table that doesn't exist at all is a 404 too.
    assertErrorType(
        () ->
            icebergClient.reportMetrics(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "missingTable", scanReport()),
        404,
        NoSuchTableException.class);

    // The non-prefixed URL isn't routed, matching the other Iceberg endpoints.
    assertThat(
            postJson(
                    TEST_BASE_NON_PREFIX
                        + "/namespaces/"
                        + TestUtils.SCHEMA_NAME
                        + "/tables/"
                        + TestUtils.TABLE_NAME
                        + "/metrics",
                    scanReportJson())
                .status()
                .code())
        .isEqualTo(404);
  }

  @Test
  public void testListNamespacesReturnsEveryNamespace() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    // One namespace more than the repository returns in a single page
    List<String> created = new ArrayList<>();
    for (int i = 0; i <= PAGE_SIZE; i++) {
      String name = "schema_%03d".formatted(i);
      schemaOperations.createSchema(
          new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(name));
      created.add(name);
    }

    // A request that does not ask to paginate is answered with the whole listing and no token,
    // which the REST spec requires of a server that does paginate.
    ListNamespacesResponse listed = listedNamespaces("");
    assertThat(listed.namespaces()).map(Namespace::toString).containsExactlyElementsOf(created);
    assertThat(listed.nextPageToken()).isNull();
    // Naming a size without opening a paginated listing does not paginate either.
    assertThat(listedNamespaces("?pageSize=10").namespaces()).hasSize(created.size());

    // Opening one with an empty token, as Iceberg's client does, answers a page and a token; the
    // pages together are the same listing, each namespace once.
    List<String> paged = new ArrayList<>();
    String pageToken = "";
    int pages = 0;
    do {
      ListNamespacesResponse page = listedNamespaces("?pageToken=" + pageToken);
      page.namespaces().forEach(namespace -> paged.add(namespace.toString()));
      pageToken = page.nextPageToken();
      pages++;
    } while (pageToken != null);
    assertThat(pages).isEqualTo(2);
    assertThat(paged).containsExactlyElementsOf(created);

    // pageSize is the upper bound on one page.
    assertThat(listedNamespaces("?pageToken=&pageSize=10").namespaces()).hasSize(10);
    // A size the spec does not allow is a bad request rather than a page of some other size, and
    // says so in the same words whether it is below the minimum or not a number at all.
    assertRejectedPageSize("0", "Invalid pageSize: 0. It must be a whole number of at least 1.");
    assertRejectedPageSize("-1", "Invalid pageSize: -1. It must be a whole number of at least 1.");
    assertRejectedPageSize(
        "ten", "Invalid pageSize: ten. It must be a whole number of at least 1.");
  }

  @Test
  public void testListTablesReturnsTablesBeyondTheFirstPage()
      throws ApiException, IOException, URISyntaxException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));

    // Fill the first page with tables the Iceberg endpoints don't serve, so that the uniform tables
    // sort onto the second page
    for (int i = 0; i < PAGE_SIZE; i++) {
      createTable("delta_%03d".formatted(i));
    }
    setUniformMetadata(createTable("uniform_table"), writeIcebergMetadata());
    setUniformMetadata(createTable("uniform_table_b"), writeIcebergMetadata());

    ListTablesResponse listed = listedTables("");
    assertThat(listed.identifiers())
        .containsExactly(
            TableIdentifier.of(Namespace.of(TestUtils.SCHEMA_NAME), "uniform_table"),
            TableIdentifier.of(Namespace.of(TestUtils.SCHEMA_NAME), "uniform_table_b"));
    assertThat(listed.nextPageToken()).isNull();

    // A page of one, opened the way Iceberg's client opens a paginated listing. The hundred rows
    // that carry no Iceberg metadata are not part of this listing at all, so the first page is the
    // first uniform table rather than the empty page those rows would otherwise make.
    ListTablesResponse firstPage = listedTables("?pageToken=&pageSize=1");
    assertThat(firstPage.identifiers())
        .containsExactly(TableIdentifier.of(Namespace.of(TestUtils.SCHEMA_NAME), "uniform_table"));
    assertThat(firstPage.nextPageToken()).isNotNull();

    // The token resumes after the table just listed, and following it to the end yields the same
    // listing once. A full page always carries a token, so the last one holds nothing: a client
    // must follow the token rather than stop at an empty page -- which is also what the response
    // filter can leave behind once permissions are applied to a page.
    List<TableIdentifier> paged = new ArrayList<>(firstPage.identifiers());
    String pageToken = firstPage.nextPageToken();
    do {
      ListTablesResponse page = listedTables("?pageToken=" + pageToken + "&pageSize=1");
      paged.addAll(page.identifiers());
      pageToken = page.nextPageToken();
    } while (pageToken != null);
    assertThat(paged).containsExactlyElementsOf(listed.identifiers());
  }

  @Test
  public void testUnroutedIcebergRequestsAnswerWithAnIcebergError() {
    // These paths are answered before any service is reached, so nothing here needs a catalog, a
    // schema or a table to exist.

    // A path the Iceberg API does not serve is answered before any service is reached, so the
    // service's own handler never sees it. The response still has to be an error document Iceberg's
    // parser can read.
    AggregatedHttpResponse resp =
        client
            .get(TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/views")
            .aggregate()
            .join();
    assertIcebergStatusDocument(resp, 404, NotFoundException.class, "Not Found");

    // Same for a method a served path does not accept: the namespaces collection serves listing
    // and creation but not DELETE. Iceberg has no exception of its own for 405.
    resp = client.delete(TEST_BASE_PREFIX + "/namespaces").aggregate().join();
    assertIcebergStatusDocument(resp, 405, RESTException.class, "Method Not Allowed");

    // The mount point itself belongs to the Iceberg API too, even though nothing is served there,
    // so the prefix has to match it as well as the paths under it.
    WebClient rootClient =
        WebClient.builder(serverConfig.getServerUrl())
            .auth(AuthToken.ofOAuth2(serverConfig.getAuthToken()))
            .build();
    resp = rootClient.get("/api/2.1/unity-catalog/iceberg").aggregate().join();
    assertIcebergStatusDocument(resp, 404, NotFoundException.class, "Not Found");

    // Paths outside the Iceberg API keep Armeria's own rendering, whether they are another UC API
    // or the server root.
    AggregatedHttpResponse outside =
        rootClient.get("/api/2.1/unity-catalog/no_such_endpoint").aggregate().join();
    assertThat(outside.status().code()).isEqualTo(404);
    assertThat(outside.contentType()).isNotEqualTo(MediaType.JSON);

    outside = rootClient.get("/").aggregate().join();
    assertThat(outside.status().code()).isEqualTo(200);
    assertThat(outside.contentUtf8()).isEqualTo("Hello, Unity Catalog!");
  }

  /**
   * Asserts the response is the Iceberg error document a status raised before any service was
   * reached has to be rendered as: Iceberg's own media type, the status in the body as well as on
   * the response, and a type Iceberg's client knows.
   */
  private static void assertIcebergStatusDocument(
      AggregatedHttpResponse resp,
      int expectedCode,
      Class<?> expectedType,
      String expectedMessage) {
    assertThat(resp.status().code()).isEqualTo(expectedCode);
    assertThat(resp.contentType()).isEqualTo(MediaType.JSON);
    ErrorResponse error = ErrorResponseParser.fromJson(resp.contentUtf8());
    assertThat(error.code()).isEqualTo(expectedCode);
    assertThat(error.type()).isEqualTo(expectedType.getSimpleName());
    assertThat(error.message()).isEqualTo(expectedMessage);
  }

  /**
   * Asserts the response is an Iceberg error whose type is the given Iceberg exception. The type is
   * what Iceberg's client reads to decide which exception to raise, so it has to be a name the
   * client knows, never an internal Unity Catalog one.
   */
  private static void assertErrorType(
      AggregatedHttpResponse resp, int expectedCode, Class<? extends Exception> expectedType) {
    assertThat(resp.status().code()).isEqualTo(expectedCode);
    ErrorResponse error = ErrorResponseParser.fromJson(resp.contentUtf8());
    assertThat(error.type()).isEqualTo(expectedType.getSimpleName());
    assertThat(error.code()).isEqualTo(expectedCode);
  }

  /**
   * As {@link #assertErrorType} but for a typed {@link IcebergRestClient} call, which throws {@link
   * ApiException} carrying the Iceberg error body on a non-2xx response.
   */
  private static void assertErrorType(
      Executable call, int expectedCode, Class<? extends Exception> expectedType) {
    ApiException e = assertThrows(ApiException.class, call);
    assertThat(e.getCode()).isEqualTo(expectedCode);
    ErrorResponse error = ErrorResponseParser.fromJson(e.getResponseBody());
    assertThat(error.type()).isEqualTo(expectedType.getSimpleName());
    assertThat(error.code()).isEqualTo(expectedCode);
  }

  @Test
  public void testLoadTableSnapshotsParameter() throws Exception {
    createUniformIcebergTable("/iceberg.metadata.two-snapshots.json");
    // The default is every snapshot the metadata holds, which includes the one no ref points at.
    assertThat(
            loadedSnapshotIds(
                icebergClient.loadTable(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)))
        .hasSize(2);
    assertThat(
            loadedSnapshotIds(
                icebergClient.loadTable(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, "all")))
        .hasSize(2);

    // "refs" asks for only the snapshots the table's refs point at.
    LoadTableResponse loaded =
        icebergClient.loadTable(
            TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, "refs");
    assertThat(loadedSnapshotIds(loaded))
        .containsExactly(loaded.tableMetadata().currentSnapshot().snapshotId());
    // The rest of the metadata is the same table, so a client can still use what it got back.
    assertThat(loaded.tableMetadata().metadataFileLocation())
        .isEqualTo(
            icebergClient
                .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME)
                .tableMetadata()
                .metadataFileLocation());

    // Any other value is a bad request rather than a silently complete response.
    assertErrorType(
        () ->
            icebergClient.loadTable(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, "some"),
        400,
        BadRequestException.class);
  }

  @Test
  public void testLoadTableConditionalGet() throws Exception {
    createUniformIcebergTable("/iceberg.metadata.two-snapshots.json");
    String tablePath =
        TEST_BASE_PREFIX
            + "/namespaces/"
            + TestUtils.SCHEMA_NAME
            + "/tables/"
            + TestUtils.TABLE_NAME;

    AggregatedHttpResponse loaded = client.get(tablePath).aggregate().join();
    assertThat(loaded.status().code()).isEqualTo(200);
    String etag = loaded.headers().get(HttpHeaderNames.ETAG);
    // Weak, because the tag names the metadata version rather than the bytes of one response.
    assertThat(etag).startsWith("W/\"").endsWith("\"");
    // The tag must not hand out the metadata file location.
    assertThat(etag).doesNotContain("iceberg.metadata");

    // A caller that already holds this version gets a bodiless 304.
    AggregatedHttpResponse notModified = conditionalGet(tablePath, etag);
    assertThat(notModified.status().code()).isEqualTo(304);
    assertThat(notModified.content().isEmpty()).isTrue();
    assertThat(notModified.headers().get(HttpHeaderNames.ETAG)).isEqualTo(etag);

    // The header may list several tags; ours being one of them is enough.
    assertThat(conditionalGet(tablePath, "W/\"0\", " + etag).status().code()).isEqualTo(304);

    // A tag from some other version, and the wildcard, both get the full response.
    assertThat(conditionalGet(tablePath, "W/\"0\"").status().code()).isEqualTo(200);
    assertThat(conditionalGet(tablePath, "*").status().code()).isEqualTo(200);

    // "refs" returns a different body for the same version, so it carries its own tag and is not
    // answered from a copy the default response handed out.
    String refsPath = tablePath + "?snapshots=refs";
    String refsETag = client.get(refsPath).aggregate().join().headers().get(HttpHeaderNames.ETAG);
    assertThat(refsETag).isNotEqualTo(etag);
    assertThat(conditionalGet(refsPath, etag).status().code()).isEqualTo(200);
    assertThat(conditionalGet(refsPath, refsETag).status().code()).isEqualTo(304);

    // An invalid snapshots value is still rejected rather than answered from the caller's copy.
    assertThat(conditionalGet(tablePath + "?snapshots=some", etag).status().code()).isEqualTo(400);

    // Moving the metadata pointer, as a commit does, retires the tag the caller holds.
    TableInfo table =
        tableOperations.getTable(
            TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + TestUtils.TABLE_NAME);
    Path committed =
        Files.copy(
            icebergTableLocation.resolve("iceberg.metadata.json"),
            icebergTableLocation.resolve("committed.metadata.json"));
    setUniformMetadata(table, committed);

    AggregatedHttpResponse reloaded = conditionalGet(tablePath, etag);
    assertThat(reloaded.status().code()).isEqualTo(200);
    assertThat(reloaded.headers().get(HttpHeaderNames.ETAG)).isNotEqualTo(etag);

    // Released Iceberg clients keep response headers in a map keyed by the name as received and
    // look this one up as "ETag", so the name has to reach the wire spelled that way.
    assertThat(responseHead(tablePath)).contains("ETag: W/\"");
  }

  /**
   * Reads a response head straight off the socket. Both Armeria's client and the JDK's lowercase
   * header names as they parse them, so neither can see how the server spelled them.
   */
  private String responseHead(String path) throws IOException {
    URI server = URI.create(serverConfig.getServerUrl());
    try (Socket socket = new Socket(server.getHost(), server.getPort())) {
      socket
          .getOutputStream()
          .write(
              ("GET "
                      + ICEBERG_BASE_PATH
                      + path
                      + " HTTP/1.1\r\nHost: "
                      + server.getAuthority()
                      + "\r\nAuthorization: Bearer "
                      + serverConfig.getAuthToken()
                      + "\r\nConnection: close\r\n\r\n")
                  .getBytes(StandardCharsets.UTF_8));
      String response = new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      int endOfHead = response.indexOf("\r\n\r\n");
      return endOfHead < 0 ? response : response.substring(0, endOfHead);
    }
  }

  private AggregatedHttpResponse conditionalGet(String path, String ifNoneMatch) {
    return client
        .execute(
            RequestHeaders.of(HttpMethod.GET, path, HttpHeaderNames.IF_NONE_MATCH, ifNoneMatch))
        .aggregate()
        .join();
  }

  private static List<Long> loadedSnapshotIds(LoadTableResponse loaded) {
    return loaded.tableMetadata().snapshots().stream().map(Snapshot::snapshotId).toList();
  }

  /**
   * A native properties update that deadlocks with a namespace property update, which deletes the
   * property rows before it writes the schema row, is a retryable 503, never a 500. It runs on its
   * own catalog.
   */
  private void assertNativePropertiesUpdateRacingANamespacePropertyUpdateIsNotInternal()
      throws Exception {
    String catalog = "lock_cycle";
    String fullName = catalog + "." + TestUtils.SCHEMA_NAME;
    catalogOperations.createCatalog(new CreateCatalog().name(catalog));
    UUID id =
        UUID.fromString(
            schemaOperations
                .createSchema(
                    new CreateSchema()
                        .catalogName(catalog)
                        .name(TestUtils.SCHEMA_NAME)
                        .properties(Map.of("a", "1")))
                .getSchemaId());
    AtomicReference<Session> namespaceUpdate = new AtomicReference<>();

    try {
      testDatabase.runBlockedByHeldWrite(
          // The namespace update's first step: the property rows are deleted and flushed.
          held -> {
            namespaceUpdate.set(held);
            held.createMutationQuery("delete from PropertyDAO p where p.entityId = :id")
                .setParameter("id", id)
                .executeUpdate();
          },
          // Its second step: the schema row. The native update holds that row and waits for the
          // property rows, so this closes a lock cycle.
          () ->
              TestDatabase.setColumn(
                  namespaceUpdate.get(), SchemaInfoDAO.class, id, "updatedBy", "namespace"),
          () ->
              schemaOperations.updateSchema(
                  fullName, new UpdateSchema().properties(Map.of("c", "3"))));
    } catch (ApiException e) {
      assertThat(e.getCode()).isEqualTo(503);
    }
  }

  @Test
  public void testUpdateNamespaceProperties() throws Exception {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema()
            .catalogName(TestUtils.CATALOG_NAME)
            .name(TestUtils.SCHEMA_NAME)
            .properties(Map.of("keep", "me", "drop", "this")));
    String propertiesPath =
        TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/properties";

    // What was set, what was removed, and what could not be removed because it was not there.
    AggregatedHttpResponse resp =
        postJson(
            propertiesPath,
            "{\"removals\": [\"drop\", \"absent\"], \"updates\": {\"added\": \"value\"}}");
    assertThat(resp.status().code()).isEqualTo(200);
    UpdateNamespacePropertiesResponse updated =
        IcebergObjectMapper.mapper()
            .readValue(resp.contentUtf8(), UpdateNamespacePropertiesResponse.class);
    assertThat(updated.updated()).containsExactly("added");
    assertThat(updated.removed()).containsExactly("drop");
    assertThat(updated.missing()).containsExactly("absent");

    // The namespace itself reflects the patch: keys not mentioned are left alone.
    assertThat(namespaceProperties(TestUtils.SCHEMA_NAME))
        .containsOnly(Map.entry("keep", "me"), Map.entry("added", "value"));

    // Removing every key leaves the namespace with none. Worth pinning separately: a patch that
    // ends in an empty property set is what a later "nothing to write" shortcut would get wrong.
    resp = postJson(propertiesPath, "{\"removals\": [\"keep\", \"added\"], \"updates\": {}}");
    assertThat(resp.status().code()).isEqualTo(200);
    updated =
        IcebergObjectMapper.mapper()
            .readValue(resp.contentUtf8(), UpdateNamespacePropertiesResponse.class);
    assertThat(updated.removed()).containsExactlyInAnyOrder("keep", "added");
    assertThat(updated.updated()).isEmpty();
    assertThat(namespaceProperties(TestUtils.SCHEMA_NAME)).isEmpty();

    // A key both set and removed is the spec's 422, and a namespace that does not exist is a 404.
    resp =
        postJson(propertiesPath, "{\"removals\": [\"both\"], \"updates\": {\"both\": \"value\"}}");
    assertThat(resp.status().code()).isEqualTo(422);
    assertThat(ErrorResponseParser.fromJson(resp.contentUtf8()).type())
        .isEqualTo(UnprocessableEntityException.class.getSimpleName());
    resp =
        postJson(
            TEST_BASE_PREFIX + "/namespaces/noSuchSchema/properties",
            "{\"removals\": [], \"updates\": {\"a\": \"b\"}}");
    assertThat(resp.status().code()).isEqualTo(404);

    assertNativePropertiesUpdateRacingANamespacePropertyUpdateIsNotInternal();
  }

  /**
   * A namespace created with a location keeps it as the schema's storage root, its comment as the
   * schema's comment, and its managed tables under that root. The comment can be patched like a
   * property, while the location cannot be changed or removed. A plain {@code comment} or {@code
   * location} property written before either became part of the schema is still readable and
   * removable.
   */
  @Test
  public void testUpdateNamespaceCommentAndLocation() throws Exception {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    String storageRoot = NormalizedURL.from(icebergTableLocation.toUri()).toString();
    icebergClient.createNamespace(
        TestUtils.CATALOG_NAME,
        CreateNamespaceRequest.builder()
            .withNamespace(Namespace.of("located"))
            .setProperties(new HashMap<>(Map.of("location", storageRoot)))
            .build());
    SchemaInfo schema = schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".located");
    assertThat(schema.getStorageRoot()).isEqualTo(storageRoot);
    assertThat(schema.getStorageLocation()).startsWith(storageRoot + "/");
    assertThat(namespaceProperties("located")).containsOnly(Map.entry("location", storageRoot));
    String propertiesPath = TEST_BASE_PREFIX + "/namespaces/located/properties";

    // The comment is the schema's comment, and patching other properties leaves it alone.
    UpdateNamespacePropertiesResponse updated =
        updateNamespace(propertiesPath, "{\"updates\": {\"comment\": \"notes\"}}");
    assertThat(updated.updated()).containsExactly("comment");
    schema = schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".located");
    assertThat(schema.getComment()).isEqualTo("notes");
    assertThat(schema.getProperties()).isNullOrEmpty();
    updateNamespace(propertiesPath, "{\"updates\": {\"purpose\": \"demo\"}}");
    assertThat(namespaceProperties("located"))
        .containsOnly(
            Map.entry("location", storageRoot),
            Map.entry("comment", "notes"),
            Map.entry("purpose", "demo"));
    updated = updateNamespace(propertiesPath, "{\"removals\": [\"purpose\"]}");
    assertThat(updated.removed()).containsExactly("purpose");
    assertThat(schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".located").getComment())
        .isEqualTo("notes");

    // The location cannot be changed or removed, and a patch that tries changes nothing.
    Map<String, String> before = namespaceProperties("located");
    assertThat(before)
        .containsOnly(Map.entry("location", storageRoot), Map.entry("comment", "notes"));
    for (String body :
        List.of(
            "{\"updates\": {\"location\": \"s3://bucket/new\"}}",
            "{\"removals\": [\"location\"]}",
            // A comment change in the same patch is not applied either.
            "{\"updates\": {\"location\": \"s3://bucket/new\", \"comment\": \"changed\"}}",
            "{\"updates\": {\"comment\": \"changed\"}, \"removals\": [\"location\"]}")) {
      assertErrorType(postJson(propertiesPath, body), 501, UnsupportedOperationException.class);
      assertThat(namespaceProperties("located")).as(body).isEqualTo(before);
    }
    // A location patch of a namespace that does not exist is a 404, like any other patch.
    assertErrorType(
        postJson(
            TEST_BASE_PREFIX + "/namespaces/missing/properties",
            "{\"updates\": {\"location\": \"s3://bucket/new\"}}"),
        404,
        NoSuchNamespaceException.class);

    // Removing the comment clears it; removing it again reports it missing.
    updated = updateNamespace(propertiesPath, "{\"removals\": [\"comment\"]}");
    assertThat(updated.removed()).containsExactly("comment");
    assertThat(schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".located").getComment())
        .isNull();
    updated = updateNamespace(propertiesPath, "{\"removals\": [\"comment\"]}");
    assertThat(updated.missing()).containsExactly("comment");
    assertThat(namespaceProperties("located")).containsOnly(Map.entry("location", storageRoot));

    // A managed table in the namespace is stored under its location.
    LoadTableResponse created =
        icebergClient.createTable(
            TestUtils.CATALOG_NAME,
            "located",
            CreateTableRequest.builder()
                .withName("managed")
                .withSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())))
                .build());
    assertThat(created.tableMetadata().location())
        .startsWith(schema.getStorageLocation() + "/tables/");
    assertThat(tableOperations.getTable(TestUtils.CATALOG_NAME + ".located.managed"))
        .extracting(TableInfo::getTableType, TableInfo::getStorageLocation)
        .containsExactly(TableType.MANAGED, created.tableMetadata().location());

    // A location property written before locations became storage roots names no storage root.
    // Such a schema cannot be given one, but the old property can still be removed.
    schemaOperations.createSchema(
        new CreateSchema()
            .catalogName(TestUtils.CATALOG_NAME)
            .name("unlocated")
            .properties(Map.of("location", "s3://bucket/old")));
    assertThat(namespaceProperties("unlocated")).isEmpty();
    String unlocatedPath = TEST_BASE_PREFIX + "/namespaces/unlocated/properties";
    assertErrorType(
        postJson(unlocatedPath, "{\"updates\": {\"location\": \"s3://bucket/new\"}}"),
        501,
        UnsupportedOperationException.class);
    assertThat(schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".unlocated").getStorageRoot())
        .isNull();
    updated = updateNamespace(unlocatedPath, "{\"removals\": [\"location\"]}");
    assertThat(updated.removed()).containsExactly("location");
    assertThat(schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".unlocated").getProperties())
        .isNullOrEmpty();

    // A plain comment property from before reads as the comment unless the schema has its own,
    // and a comment update or removal drops it.
    for (String name : List.of("legacy_set", "legacy_removed")) {
      schemaOperations.createSchema(
          new CreateSchema()
              .catalogName(TestUtils.CATALOG_NAME)
              .name(name)
              .properties(Map.of("comment", "old", "purpose", "demo")));
      assertThat(namespaceProperties(name))
          .containsOnly(Map.entry("comment", "old"), Map.entry("purpose", "demo"));
    }
    schemaOperations.createSchema(
        new CreateSchema()
            .catalogName(TestUtils.CATALOG_NAME)
            .name("shadowed")
            .comment("native")
            .properties(Map.of("comment", "old")));
    assertThat(namespaceProperties("shadowed")).containsOnly(Map.entry("comment", "native"));

    updateNamespace(
        TEST_BASE_PREFIX + "/namespaces/legacy_set/properties",
        "{\"updates\": {\"comment\": \"new\"}}");
    schema = schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".legacy_set");
    assertThat(schema.getComment()).isEqualTo("new");
    assertThat(schema.getProperties()).isEqualTo(Map.of("purpose", "demo"));
    assertThat(namespaceProperties("legacy_set"))
        .containsOnly(Map.entry("comment", "new"), Map.entry("purpose", "demo"));

    updated =
        updateNamespace(
            TEST_BASE_PREFIX + "/namespaces/legacy_removed/properties",
            "{\"removals\": [\"comment\"]}");
    assertThat(updated.removed()).containsExactly("comment");
    assertThat(updated.missing()).isEmpty();
    schema = schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".legacy_removed");
    assertThat(schema.getComment()).isNull();
    assertThat(schema.getProperties()).isEqualTo(Map.of("purpose", "demo"));
    assertThat(namespaceProperties("legacy_removed")).containsOnly(Map.entry("purpose", "demo"));

    // Removing the comment of the shadowed schema clears both.
    updateNamespace(
        TEST_BASE_PREFIX + "/namespaces/shadowed/properties", "{\"removals\": [\"comment\"]}");
    schema = schemaOperations.getSchema(TestUtils.CATALOG_NAME + ".shadowed");
    assertThat(schema.getComment()).isNull();
    assertThat(schema.getProperties()).isNullOrEmpty();
    assertThat(namespaceProperties("shadowed")).isEmpty();
  }

  private UpdateNamespacePropertiesResponse updateNamespace(String path, String body)
      throws IOException {
    AggregatedHttpResponse resp = postJson(path, body);
    assertThat(resp.status().code()).isEqualTo(200);
    return IcebergObjectMapper.mapper()
        .readValue(resp.contentUtf8(), UpdateNamespacePropertiesResponse.class);
  }

  /**
   * Properties the database cannot store are a 400 on the Iceberg namespace and table updates too.
   * A storable update sent with the bad property is not applied either, and the stored properties
   * stay exactly as they were. The null-value case is covered on the UC REST paths.
   */
  @Test
  public void testIcebergUpdatesRejectUnstorableProperties() throws Exception {
    createCatalogAndNamespace();
    createManagedIcebergTable("unstorable");
    String tableFullName = TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + ".unstorable";
    String propertiesPath =
        TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/properties";
    assertThat(postJson(propertiesPath, "{\"updates\": {\"kept\": \"v\"}}").status().code())
        .isEqualTo(200);
    icebergClient.updateTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        "unstorable",
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("kept", "v")))));
    Map<String, String> namespaceBefore = namespaceProperties(TestUtils.SCHEMA_NAME);
    Map<String, String> tableBefore = tableOperations.getTable(tableFullName).getProperties();
    assertThat(namespaceBefore).containsEntry("kept", "v");
    assertThat(tableBefore).containsEntry("kept", "v");

    for (TestUtils.UnstorableProperties unstorableCase : TestUtils.UNSTORABLE_PROPERTIES) {
      Map<String, String> updates = unstorableCase.properties();
      if (updates.containsValue(null)) {
        continue;
      }
      updates.put("kept", "changed");
      String message = unstorableCase.message();

      AggregatedHttpResponse resp =
          postJson(
              propertiesPath,
              IcebergObjectMapper.mapper().writeValueAsString(Map.of("updates", updates)));
      assertThat(resp.status().code()).isEqualTo(400);
      assertThat(ErrorResponseParser.fromJson(resp.contentUtf8()).message()).startsWith(message);
      assertThat(namespaceProperties(TestUtils.SCHEMA_NAME)).isEqualTo(namespaceBefore);

      UpdateTableRequest commit =
          new UpdateTableRequest(List.of(), List.of(new MetadataUpdate.SetProperties(updates)));
      TestUtils.assertIcebergApiException(
          () ->
              icebergClient.updateTable(
                  TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "unstorable", commit),
          400,
          message);
      assertThat(tableOperations.getTable(tableFullName).getProperties()).isEqualTo(tableBefore);
    }
  }

  /** The properties the namespace reports, as a client reading it back would see them. */
  private Map<String, String> namespaceProperties(String namespace) throws IOException {
    AggregatedHttpResponse resp =
        client.get(TEST_BASE_PREFIX + "/namespaces/" + namespace).aggregate().join();
    assertThat(resp.status().code()).isEqualTo(200);
    return IcebergObjectMapper.mapper()
        .readValue(resp.contentUtf8(), GetNamespaceResponse.class)
        .properties();
  }

  @Test
  public void testListNamespacesUnderAParent() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));

    // A namespace that exists has no children, because Unity Catalog has no nested namespaces.
    AggregatedHttpResponse resp =
        client
            .get(TEST_BASE_PREFIX + "/namespaces?parent=" + TestUtils.SCHEMA_NAME)
            .aggregate()
            .join();
    assertThat(resp.status().code()).isEqualTo(200);
    assertThat(
            IcebergObjectMapper.mapper()
                .readValue(resp.contentUtf8(), ListNamespacesResponse.class)
                .namespaces())
        .isEmpty();

    // A parent that does not exist is a 404, not an empty listing: the client has to be able to
    // tell "this namespace has no children" from "there is no such namespace".
    resp = client.get(TEST_BASE_PREFIX + "/namespaces?parent=noSuchSchema").aggregate().join();
    assertThat(resp.status().code()).isEqualTo(404);
    assertThat(ErrorResponseParser.fromJson(resp.contentUtf8()).type())
        .isEqualTo(NoSuchNamespaceException.class.getSimpleName());

    // A nested parent, joined with %1F, matches no schema either, so it is missing as well.
    assertErrorType(
        client.get(TEST_BASE_PREFIX + "/namespaces?parent=nested%1Fnamespace").aggregate().join(),
        404,
        NoSuchNamespaceException.class);

    // An empty parent is not a parent at all, so the listing is the whole one.
    resp = client.get(TEST_BASE_PREFIX + "/namespaces?parent=").aggregate().join();
    assertThat(resp.status().code()).isEqualTo(200);
    assertThat(
            IcebergObjectMapper.mapper()
                .readValue(resp.contentUtf8(), ListNamespacesResponse.class)
                .namespaces())
        .containsExactly(Namespace.of(TestUtils.SCHEMA_NAME));

    // A catalog that does not exist is a 404 whether or not a parent is asked for.
    resp =
        client
            .get("/v1/catalogs/noSuchCatalog/namespaces?parent=" + TestUtils.SCHEMA_NAME)
            .aggregate()
            .join();
    assertThat(resp.status().code()).isEqualTo(404);
  }

  @Test
  public void testReportMetricsRejectsAnUnreadableBodyWithoutLeakingTheParser() throws Exception {
    createUniformIcebergTable();
    String metricsPath =
        TEST_BASE_PREFIX
            + "/namespaces/"
            + TestUtils.SCHEMA_NAME
            + "/tables/"
            + TestUtils.TABLE_NAME
            + "/metrics";

    // A body that is missing, one that is not JSON at all, and one that is JSON the endpoint cannot
    // map are all rejected as bad requests named in Iceberg's vocabulary rather than the
    // converter's, and each says which of the three it was.
    assertUnreadableBody(postJson(metricsPath, ""), "Malformed request body: no content");
    assertUnreadableBody(postJson(metricsPath, "{"), "Malformed request body: not valid JSON");
    // The mapped shape is where the reader would otherwise name the Java type it was mapping onto.
    assertUnreadableBody(
        postJson(TEST_BASE_PREFIX + "/namespaces", "{\"namespace\": [\"x\"], \"properties\": 5}"),
        "Malformed request body: not the structure this endpoint accepts");
  }

  /**
   * Asserts the response rejects the body as unreadable without quoting the JSON reader: neither
   * the parser's own classes, nor the Java types it was mapping the body onto, nor the location it
   * had reached in the body belong in an error a client is shown.
   */
  private static void assertUnreadableBody(AggregatedHttpResponse resp, String expectedMessage) {
    assertThat(resp.status().code()).isEqualTo(400);
    ErrorResponse error = ErrorResponseParser.fromJson(resp.contentUtf8());
    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo(BadRequestException.class.getSimpleName());
    assertThat(error.message()).isEqualTo(expectedMessage);
  }

  @Test
  public void testLoadTableWhoseMetadataCannotBeRead() throws Exception {
    createUniformIcebergTable();
    // The catalog still lists the table; the file its metadata pointer names is gone.
    Files.delete(icebergTableLocation.resolve("iceberg.metadata.json"));

    ApiException e =
        assertThrows(
            ApiException.class,
            () ->
                icebergClient.loadTable(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME));

    // A table whose metadata cannot be read is a server-side failure, not a missing table, so the
    // type has to be one that means that: a 500 typed "NotFoundException" describes the failure as
    // something the client could act on.
    assertThat(e.getCode()).isEqualTo(500);
    ErrorResponse error = ErrorResponseParser.fromJson(e.getResponseBody());
    assertThat(error.code()).isEqualTo(500);
    assertThat(error.type()).isEqualTo(ServiceFailureException.class.getSimpleName());
    // The message says the table could not be read, and where the server keeps its files is not the
    // client's business.
    assertThat(error.message()).isEqualTo("Could not read this table");
    assertThat(error.message()).doesNotContain(icebergTableLocation.toString());
  }

  @Test
  public void testGeoTypeTableLifecycleAndRejection() throws ApiException, IOException {
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    icebergClient.createNamespace(
        TestUtils.CATALOG_NAME,
        CreateNamespaceRequest.builder()
            .withNamespace(Namespace.of(TestUtils.SCHEMA_NAME))
            .build());
    String location =
        Files.createTempDirectory(testDirectoryRoot, "iceberg-geo-table").toUri().toString();
    Schema initialSchema =
        new Schema(
            Types.NestedField.optional(1, "geom", Types.GeometryType.crs84()),
            Types.NestedField.optional(
                2,
                "geog",
                Types.GeographyType.of(
                    "EPSG:4326", org.apache.iceberg.types.EdgeAlgorithm.KARNEY)));

    CreateTableRequest createRequest =
        CreateTableRequest.builder()
            .withName(TestUtils.TABLE_NAME)
            .withSchema(initialSchema)
            .withLocation(location)
            .setProperty("format-version", "3")
            .build();
    LoadTableResponse created =
        icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, createRequest);
    String tableUuid = created.tableMetadata().uuid();

    TableInfo tableInfo = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertThat(tableInfo.getColumns())
        .extracting(ColumnInfo::getName, ColumnInfo::getTypeName, ColumnInfo::getTypeText)
        .containsExactly(
            org.assertj.core.api.Assertions.tuple(
                "geom", ColumnTypeName.GEOMETRY, "geometry(OGC:CRS84)"),
            org.assertj.core.api.Assertions.tuple(
                "geog", ColumnTypeName.GEOGRAPHY, "geography(EPSG:4326, karney)"));
    assertThat(tableInfo.getColumns().get(0).getTypeJson())
        .contains("\"type\":\"geometry(OGC:CRS84)\"");
    assertThat(tableInfo.getColumns().get(1).getTypeJson())
        .contains("\"type\":\"geography(EPSG:4326, karney)\"");

    Schema updatedSchema =
        new Schema(
            Types.NestedField.optional(1, "geom", Types.GeometryType.crs84()),
            Types.NestedField.optional(
                2,
                "geog",
                Types.GeographyType.of("EPSG:4326", org.apache.iceberg.types.EdgeAlgorithm.KARNEY)),
            Types.NestedField.optional(3, "geom2", Types.GeometryType.of("EPSG:4326")));
    UpdateTableRequest updateRequest =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableUUID(tableUuid)),
            List.of(
                new MetadataUpdate.AddSchema(updatedSchema),
                new MetadataUpdate.SetCurrentSchema(-1)));
    icebergClient.updateTable(
        TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME, updateRequest);

    TableInfo updatedInfo = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertThat(updatedInfo.getColumns())
        .extracting(ColumnInfo::getName, ColumnInfo::getTypeName, ColumnInfo::getTypeText)
        .containsExactly(
            org.assertj.core.api.Assertions.tuple(
                "geom", ColumnTypeName.GEOMETRY, "geometry(OGC:CRS84)"),
            org.assertj.core.api.Assertions.tuple(
                "geog", ColumnTypeName.GEOGRAPHY, "geography(EPSG:4326, karney)"),
            org.assertj.core.api.Assertions.tuple(
                "geom2", ColumnTypeName.GEOMETRY, "geometry(EPSG:4326)"));

    String rejectedLocation =
        Files.createTempDirectory(testDirectoryRoot, "iceberg-geo-bad").toUri().toString();
    Schema unsupportedSchema =
        new Schema(Types.NestedField.optional(1, "g", Types.GeometryType.of("projjson:crs_def")));
    CreateTableRequest badRequest =
        CreateTableRequest.builder()
            .withName("bad_geo_table")
            .withSchema(unsupportedSchema)
            .withLocation(rejectedLocation)
            .setProperty("format-version", "3")
            .build();
    assertErrorType(
        () -> icebergClient.createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, badRequest),
        400,
        BadRequestException.class);
  }

  /** Asserts the listing refuses the given {@code pageSize} as a bad request naming the value. */
  private void assertRejectedPageSize(String pageSize, String expectedMessage) {
    AggregatedHttpResponse resp =
        client
            .get(TEST_BASE_PREFIX + "/namespaces?pageToken=&pageSize=" + pageSize)
            .aggregate()
            .join();
    assertThat(resp.status().code()).isEqualTo(400);
    ErrorResponse error = ErrorResponseParser.fromJson(resp.contentUtf8());
    assertThat(error.type()).isEqualTo(BadRequestException.class.getSimpleName());
    assertThat(error.message()).isEqualTo(expectedMessage);
  }

  /** The namespaces the listing endpoint answers with for the given query string. */
  private ListNamespacesResponse listedNamespaces(String query) throws IOException {
    AggregatedHttpResponse resp =
        client.get(TEST_BASE_PREFIX + "/namespaces" + query).aggregate().join();
    assertThat(resp.status().code()).isEqualTo(200);
    return IcebergObjectMapper.mapper().readValue(resp.contentUtf8(), ListNamespacesResponse.class);
  }

  /** The tables the listing endpoint answers with for the given query string. */
  private ListTablesResponse listedTables(String query) throws IOException {
    AggregatedHttpResponse resp =
        client
            .get(TEST_BASE_PREFIX + "/namespaces/" + TestUtils.SCHEMA_NAME + "/tables" + query)
            .aggregate()
            .join();
    assertThat(resp.status().code()).isEqualTo(200);
    return IcebergObjectMapper.mapper().readValue(resp.contentUtf8(), ListTablesResponse.class);
  }

  private AggregatedHttpResponse postJson(String path, String body) {
    return client
        .execute(
            RequestHeaders.builder(HttpMethod.POST, path).contentType(MediaType.JSON).build(), body)
        .aggregate()
        .join();
  }

  /**
   * Asserts that committing the staged create as {@code schemaName.tableName} is rejected, and that
   * it leaves no table and no committed staging row at {@code stagingLocation}.
   */
  private void assertStagedCommitRejected(
      String schemaName, String tableName, UpdateTableRequest commit, String stagingLocation) {
    TestUtils.assertIcebergApiException(
        () -> icebergClient.updateTable(TestUtils.CATALOG_NAME, schemaName, tableName, commit),
        400,
        BadRequestException.class,
        "was created for a different catalog, schema or table name");
    TestUtils.assertIcebergApiException(
        () -> icebergClient.loadTable(TestUtils.CATALOG_NAME, schemaName, tableName), 404);
    assertThat(getStagingTableByLocation(stagingLocation).isStageCommitted()).isFalse();
  }

  private void setStagingTableSchemaId(UUID stagingTableId, UUID schemaId) {
    hibernateConfigurator
        .getSessionFactory()
        .inTransaction(
            session -> session.get(StagingTableDAO.class, stagingTableId).setSchemaId(schemaId));
  }

  private StagingTableDAO getStagingTableByLocation(String location) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session
          .createQuery(
              "FROM StagingTableDAO WHERE stagingLocation = :location", StagingTableDAO.class)
          .setParameter("location", location)
          .uniqueResult();
    }
  }

  private TableInfoDAO getTableByName(Session session, String name) {
    return session
        .createQuery("FROM TableInfoDAO WHERE name = :name", TableInfoDAO.class)
        .setParameter("name", name)
        .getSingleResult();
  }

  private static ReportMetricsRequest scanReport() {
    return ReportMetricsRequest.of(
        ImmutableScanReport.builder()
            .tableName(TestUtils.TABLE_NAME)
            .schemaId(0)
            .addProjectedFieldIds(1)
            .addProjectedFieldNames("as_int")
            .snapshotId(23L)
            .filter(Expressions.alwaysTrue())
            .scanMetrics(ScanMetricsResult.fromScanMetrics(ScanMetrics.noop()))
            .build());
  }

  private static String scanReportJson() {
    return ReportMetricsRequestParser.toJson(scanReport());
  }

  private static ReportMetricsRequest commitReport() {
    return ReportMetricsRequest.of(
        ImmutableCommitReport.builder()
            .tableName(TestUtils.TABLE_NAME)
            .snapshotId(23L)
            .sequenceNumber(4L)
            .operation("append")
            .commitMetrics(CommitMetricsResult.from(CommitMetrics.noop(), Map.of()))
            .build());
  }

  /** Creates a table that the Iceberg endpoints see, i.e. one with uniform Iceberg metadata. */
  private void createUniformIcebergTable() throws IOException, URISyntaxException, ApiException {
    createUniformIcebergTable("/iceberg.metadata.json");
  }

  private void createUniformIcebergTable(String metadataResource)
      throws IOException, URISyntaxException, ApiException {
    Path metadataFile = writeIcebergMetadata(metadataResource);
    catalogOperations.createCatalog(
        new CreateCatalog().name(TestUtils.CATALOG_NAME).comment(TestUtils.COMMENT));
    schemaOperations.createSchema(
        new CreateSchema().catalogName(TestUtils.CATALOG_NAME).name(TestUtils.SCHEMA_NAME));
    setUniformMetadata(createTable(TestUtils.TABLE_NAME, icebergTableLocation), metadataFile);
  }

  /** Makes a table visible to the Iceberg endpoints by giving it uniform Iceberg metadata. */
  private void setUniformMetadata(TableInfo tableInfo, Path metadataFile) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction tx = session.beginTransaction();
      UUID tableId = UUID.fromString(Objects.requireNonNull(tableInfo.getTableId()));
      TableInfoDAO tableInfoDAO = session.get(TableInfoDAO.class, tableId);
      assertThat(tableInfoDAO).isNotNull();
      tableInfoDAO.setIcebergMetadataLocation(metadataFile.toUri().toString());
      session.merge(tableInfoDAO);
      tx.commit();
    }
  }

  /**
   * Creates a plain UC table, i.e. one without uniform Iceberg metadata, in its own directory,
   * since tables may not share storage.
   */
  private TableInfo createTable(String tableName) throws ApiException, IOException {
    return createTable(tableName, testDirectoryRoot.resolve("tables").resolve(tableName));
  }

  private TableInfo createTable(String tableName, Path location) throws ApiException, IOException {
    return tableOperations.createTable(
        new CreateTable()
            .name(tableName)
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("as_int")
                        .typeText("INTEGER")
                        .typeJson(
                            "{\"name\":\"as_int\",\"type\":\"integer\","
                                + "\"nullable\":true,\"metadata\":{}}")
                        .typeName(ColumnTypeName.INT)
                        .typePrecision(10)
                        .typeScale(0)
                        .position(0)
                        .nullable(true)))
            .storageLocation(location.toString())
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.DELTA));
  }

  private Path writeIcebergMetadata() throws IOException, URISyntaxException {
    return writeIcebergMetadata("/iceberg.metadata.json");
  }

  private Path writeIcebergMetadata(String resource) throws IOException, URISyntaxException {
    Path source = Path.of(Objects.requireNonNull(this.getClass().getResource(resource)).toURI());
    Path metadataFile = icebergTableLocation.resolve("iceberg.metadata.json");
    String tableLocation = NormalizedURL.from(icebergTableLocation.toUri()).toString();
    String metadata =
        Files.readString(source).replace("file:/tmp/uniform_iceberg_table", tableLocation);
    return Files.writeString(metadataFile, metadata);
  }

  /** A property update that waits for a concurrent rename of the namespace misses it. */
  @Test
  public void namespacePropertyUpdateRacingARenameIsNotFound() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    UUID schemaId =
        UUID.fromString(
            schemaOperations
                .createSchema(
                    new CreateSchema()
                        .catalogName(TestUtils.CATALOG_NAME)
                        .name(TestUtils.SCHEMA_NAME)
                        .properties(Map.of("a", "1")))
                .getSchemaId());
    String renamed = TestUtils.SCHEMA_NAME + "_renamed";

    TestUtils.assertIcebergApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, SchemaInfoDAO.class, schemaId, "name", renamed),
                () ->
                    icebergClient.updateNamespaceProperties(
                        TestUtils.CATALOG_NAME,
                        TestUtils.SCHEMA_NAME,
                        UpdateNamespacePropertiesRequest.builder().update("c", "3").build())),
        404,
        NoSuchNamespaceException.class,
        "Schema not found");

    assertThat(icebergClient.loadNamespace(TestUtils.CATALOG_NAME, renamed).properties())
        .containsEntry("a", "1")
        .doesNotContainKey("c");
  }

  /**
   * A namespace property update that loses a deadlock against a schema delete, which removes the
   * property rows before the schema row, is retryable (503), not an internal error.
   */
  @Test
  public void namespacePropertyUpdateDeadlockingWithASchemaDeleteIsUnavailable() throws Exception {
    catalogOperations.createCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
    UUID schemaId =
        UUID.fromString(
            schemaOperations
                .createSchema(
                    new CreateSchema()
                        .catalogName(TestUtils.CATALOG_NAME)
                        .name(TestUtils.SCHEMA_NAME)
                        .properties(Map.of("a", "1")))
                .getSchemaId());

    TestUtils.assertIcebergApiException(
        () ->
            runDeadlockedWithHeldDelete(
                SchemaInfoDAO.class,
                schemaId,
                () ->
                    icebergClient.updateNamespaceProperties(
                        TestUtils.CATALOG_NAME,
                        TestUtils.SCHEMA_NAME,
                        UpdateNamespacePropertiesRequest.builder().update("c", "3").build())),
        503,
        "retry");
  }
}
