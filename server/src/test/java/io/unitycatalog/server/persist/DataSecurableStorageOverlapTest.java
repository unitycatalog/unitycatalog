package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateRegisteredModel;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateStagingTable;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.CreateVolumeRequestContent;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.VolumeType;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The repositories, not the authorization layer, keep tables, volumes, registered models and
 * namespace storage roots from sharing storage, so the rule also holds when authorization is
 * disabled.
 */
class DataSecurableStorageOverlapTest {
  private static final String CATALOG = "catalog";
  private static final String SCHEMA = "schema";
  private static final String LOCATION = "s3://bucket/data/orders";
  private static final String MODEL_STORAGE_ROOT = "s3://bucket/models";
  private static final String TABLE_STORAGE_ROOT = "s3://bucket/tables";

  @TempDatabase private TestDatabase testDatabase;
  private Repositories repositories;
  private SafeCloseable requestContext;
  private int names;

  @BeforeEach
  void setUp() {
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
    Properties properties = new Properties();
    properties.setProperty("server.env", "test");
    properties.setProperty(
        ServerProperties.Property.MODEL_STORAGE_ROOT.getKey(), MODEL_STORAGE_ROOT);
    properties.setProperty(
        ServerProperties.Property.TABLE_STORAGE_ROOT.getKey(), TABLE_STORAGE_ROOT);
    SessionFactory sessionFactory = testDatabase.sessionFactory();
    repositories = new Repositories(sessionFactory, new ServerProperties(properties));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    repositories.getCatalogRepository().addCatalog(new CreateCatalog().name(CATALOG));
    repositories
        .getSchemaRepository()
        .createSchema(new CreateSchema().catalogName(CATALOG).name(SCHEMA));
  }

  @AfterEach
  void tearDown() {
    requestContext.close();
  }

  @ParameterizedTest
  @CsvSource({
    "table, table, s3://bucket/data/orders",
    "table, table, s3://bucket/data/orders/date=2026-01-01",
    "table, table, s3://bucket/data",
    "table, volume, s3://bucket/data/orders",
    "table, volume, s3://bucket/data/orders/files",
    "table, volume, s3://bucket/data",
    "volume, table, s3://bucket/data/orders",
    "volume, table, s3://bucket/data/orders/t",
    "volume, table, s3://bucket/data",
    "volume, volume, s3://bucket/data/orders",
    "volume, volume, s3://bucket/data/orders/v",
    "volume, volume, s3://bucket/data",
    "table, delta_table, s3://bucket/data/orders/t",
    "table, iceberg_location, s3://bucket/data/orders/t",
    "volume, iceberg_location, s3://bucket/data"
  })
  void externalStorageCannotOverlapAnotherDataSecurable(
      String existing, String created, String location) {
    create(existing).accept(LOCATION);

    assertInvalidArgument(() -> create(created).accept(location));
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "volume", "delta_table", "iceberg_location"})
  void disjointAndSharedPrefixSiblingsAreAllowed(String created) {
    create("table").accept(LOCATION);

    create(created).accept("s3://bucket/data/orders_archive");
    create(created).accept("s3://bucket/data/returns");
  }

  @ParameterizedTest
  @ValueSource(strings = {LOCATION, LOCATION + "/managed"})
  void namespaceStorageRootCannotBeInsideADataSecurable(String storageRoot) {
    create("table").accept(LOCATION);

    assertInvalidArgument(
        () ->
            repositories
                .getCatalogRepository()
                .addCatalog(new CreateCatalog().name("other").storageRoot(storageRoot)));
    assertInvalidArgument(
        () ->
            repositories
                .getSchemaRepository()
                .createSchema(
                    new CreateSchema()
                        .catalogName(CATALOG)
                        .name("other")
                        .storageRoot(storageRoot)));
  }

  // Credentials for the table or volume would cover the namespace's managed storage, so they would
  // be refused once it exists.
  @ParameterizedTest
  @CsvSource({
    // The storage root is at or under the table or volume.
    "s3://bucket/data/%61, s3://bucket/data/a",
    "s3://bucket/data/a, s3://bucket/data/%61/managed",
    "gs://bucket/data/%61, gs://bucket/data/a",
    "gs://bucket/data/a, gs://bucket/data/%61/managed",
    "abfss://c@account.dfs.core.windows.net/data/%61, abfs://c@account.dfs.core.windows.net/data/a",
    // S3 and GCS keys have no '..' semantics, so this root is under data/a/.
    "s3://bucket/data/%61, s3://bucket/data/a/%2E%2E/b",
    "gs://bucket/data/%61, gs://bucket/data/a/%2E%2E/b",
    // Only the managed storage under the root is at or under the table or volume.
    "s3://bucket/data/a/%5F%5Funitystorage, s3://bucket/data/a",
    "gs://bucket/data/a/%5F%5Funitystorage/catalogs, gs://bucket/data/a",
    "gs://bucket/data/a/%5F%5Funitystorage/schemas, gs://bucket/data/a",
    // Credentials leave out the query, so the namespace's managed storage is all of data/a.
    "s3://bucket/data/a/files, s3://bucket/data/a?x=1",
    "s3://bucket/data/%61/files, s3://bucket/data/a?x=1",
    "gs://bucket/data/a/files, gs://bucket/data/a#x"
  })
  void namespaceManagedStorageCannotBeInsideAnAliasOfADataSecurable(
      String location, String storageRoot) {
    create("volume").accept(location);

    boolean isSchemaOnly = location.endsWith("/schemas");
    boolean isCatalogOnly = location.endsWith("/catalogs");
    if (!isSchemaOnly) {
      assertInvalidArgument(() -> createCatalog("other", storageRoot));
    }
    if (!isCatalogOnly) {
      assertInvalidArgument(() -> createSchema("other", storageRoot));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "s3://bucket/data/%61, s3://bucket/data/ab",
    "s3://bucket/data/%61, s3://bucket/data",
    "s3://bucket/data/%61, s3://bucket2/data/a",
    "gs://bucket/data/%61, gs://bucket/data/ab",
    "gs://bucket/data/%61, gs://bucket/data",
    "abfss://c@account.dfs.core.windows.net/data/%61, abfs://c@account.dfs.core.windows.net/data"
  })
  void namespaceStorageRootCanBeOutsideAnAliasOfADataSecurable(
      String location, String storageRoot) {
    create("table").accept(location);

    createCatalog("other", storageRoot);
    createSchema("other", storageRoot);
  }

  // The default storage roots belong to no catalog or schema, so the managed table and the model
  // are checked themselves. Either creation order is refused.
  @ParameterizedTest
  @CsvSource({
    "volume, model, s3://bucket/%6Dodels",
    "table, model, s3://bucket/%6Dodels/%5F%5Funitystorage",
    "volume, staging_table, s3://bucket/%74ables",
    "table, staging_table, s3://bucket/%74ables/%5F%5Funitystorage/tables"
  })
  void defaultManagedStorageCannotBeInsideAnAliasOfADataSecurable(
      String external, String managed, String location) {
    createStoredAt(external, location);

    assertInvalidArgument(() -> createManaged(managed));
  }

  // Credentials for such a table or volume are refused, so it can't be created either, even while
  // no managed table or model is stored under the default root.
  @ParameterizedTest
  @CsvSource({
    "volume, s3://bucket/%6Dodels",
    "table, s3://bucket/%6Dodels/%5F%5Funitystorage",
    "table, s3://bucket/%74ables",
    "volume, s3://bucket/%74ables/%5F%5Funitystorage/files"
  })
  void dataSecurableCannotBeAnAliasOfUnusedDefaultManagedStorage(String external, String location) {
    assertManagedStorageOverlap(() -> create(external).accept(location));

    // One that an earlier release stored gets no credentials, as itself or as a path.
    createStoredAt(external, location);
    NormalizedURL url = NormalizedURL.from(location);
    ExternalLocationUtils utils = repositories.getExternalLocationUtils();
    assertPermissionDenied(() -> utils.getClientCredentialForPath(url));
    assertPermissionDenied(() -> utils.validatePathAccess(url));
  }

  @Test
  void pathAboveUnusedDefaultManagedStorageIsRefusedInAnotherSpelling() {
    ExternalLocationUtils utils = repositories.getExternalLocationUtils();
    assertPermissionDenied(
        () -> utils.validatePathAccess(NormalizedURL.from("s3://bucket/%74ables")));

    utils.validatePathAccess(NormalizedURL.from("s3://bucket/%74ables2"));
    utils.validatePathAccess(NormalizedURL.from("s3://bucket/%74ables/files"));
  }

  // A repeated create gets a new location, which a table or volume that an earlier release stored
  // in another spelling can overlap, so the name must be checked first.
  @Test
  void duplicateModelIsReportedBeforeAnAliasOfTheDefaultRoot() {
    createModel();
    createStoredAt("volume", "s3://bucket/%6Dodels");

    assertThatThrownBy(this::createModel)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS));
  }

  @Test
  void duplicateStagingTableIsReportedBeforeAnAliasOfTheDefaultRoot() {
    create("table").accept(LOCATION);
    createStoredAt("volume", "s3://bucket/%74ables");

    assertThatThrownBy(() -> createStagingTable("t1"))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TABLE_ALREADY_EXISTS));
  }

  @ParameterizedTest
  @CsvSource({
    "volume, model, s3://bucket/%6Dodels",
    "table, model, s3://bucket/%6Dodels",
    "volume, staging_table, s3://bucket/%74ables",
    "table, staging_table, s3://bucket/%74ables"
  })
  void dataSecurableCannotBeAnAliasOfDefaultManagedStorage(
      String external, String managed, String location) {
    createManaged(managed);

    assertManagedStorageOverlap(() -> create(external).accept(location));
  }

  @Test
  void defaultManagedStorageCanBeOutsideAnAliasOfADataSecurable() {
    create("volume").accept("s3://bucket/%6Dodels2");
    create("volume").accept("s3://bucket/%74ables/files");

    createManaged("model");
    createManaged("staging_table");
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/data", "s3://bucket"})
  void namespaceStorageRootCanBeAboveADataSecurable(String storageRoot) {
    create("table").accept(LOCATION);
    createModel();

    repositories
        .getCatalogRepository()
        .addCatalog(new CreateCatalog().name("other").storageRoot(storageRoot));
    repositories
        .getSchemaRepository()
        .createSchema(
            new CreateSchema().catalogName(CATALOG).name("other").storageRoot(storageRoot));
  }

  // A model is stored under the managed storage prefix, which no external table or volume can
  // be at or under, so only a location above it reaches the data securable check.
  @ParameterizedTest
  @CsvSource({
    "table, s3://bucket/models",
    "volume, s3://bucket/models",
    "delta_table, s3://bucket/models",
    "iceberg_location, s3://bucket/models"
  })
  void externalStorageCannotBeAboveARegisteredModel(String created, String location) {
    createModel();

    assertThatThrownBy(() -> create(created).accept(location))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining("overlaps with an existing registered model.");
  }

  @Test
  void concurrentOverlappingCreatesAdmitOnlyOne() throws Exception {
    List<String> paths = List.of(LOCATION, LOCATION, LOCATION + "/x", "s3://bucket/data");
    List<Consumer<String>> creates =
        List.of(create("table"), create("volume"), create("table"), create("volume"));
    ExecutorService pool = Executors.newFixedThreadPool(paths.size());
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<Boolean>> results =
          IntStream.range(0, paths.size())
              .mapToObj(
                  i ->
                      pool.submit(
                          () -> {
                            start.await();
                            try (SafeCloseable ignored =
                                ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/"))
                                    .push()) {
                              creates.get(i).accept(paths.get(i));
                              return true;
                            } catch (BaseException e) {
                              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                              assertThat(e.getMessage()).contains("overlaps with an existing");
                              return false;
                            }
                          }))
              .toList();
      start.countDown();
      long created = 0;
      for (Future<Boolean> result : results) {
        created += result.get() ? 1 : 0;
      }
      assertThat(created).isEqualTo(1);
    } finally {
      pool.shutdownNow();
    }
  }

  // A repeated create of a table would overlap the table itself, so the name must be checked first.
  @Test
  void icebergLocationCheckReportsATakenNameBeforeTheOverlap() {
    create("table").accept(LOCATION);

    assertThatThrownBy(
            () ->
                repositories
                    .getTableRepository()
                    .validateExternalTableLocation(
                        CATALOG,
                        SCHEMA,
                        "t1",
                        NormalizedURL.from(LOCATION),
                        DataSourceFormat.ICEBERG))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.TABLE_ALREADY_EXISTS));
  }

  @Test
  void duplicateCatalogIsReportedBeforeItsStorageRootOverlap() {
    create("table").accept(LOCATION);

    assertThatThrownBy(
            () ->
                repositories
                    .getCatalogRepository()
                    .addCatalog(new CreateCatalog().name(CATALOG).storageRoot(LOCATION)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.CATALOG_ALREADY_EXISTS));
  }

  @Test
  void droppedTableReleasesItsLocation() {
    create("table").accept(LOCATION);
    repositories.getTableRepository().deleteTable(CATALOG + "." + SCHEMA + ".t1");

    create("table").accept(LOCATION);
    assertThat(repositories.getTableRepository().getTable(CATALOG + "." + SCHEMA + ".t2"))
        .satisfies(t -> assertThat(t.getStorageLocation()).isEqualTo(LOCATION));
  }

  private Consumer<String> create(String kind) {
    String name = "t" + ++names;
    return switch (kind) {
      case "table" ->
          location -> repositories.getTableRepository().createTable(table(name, location));
      case "delta_table" ->
          location ->
              repositories
                  .getTableRepository()
                  .createTableForDelta(table(name, location), Optional.empty());
      case "volume" ->
          location ->
              repositories
                  .getVolumeRepository()
                  .createVolume(
                      new CreateVolumeRequestContent()
                          .catalogName(CATALOG)
                          .schemaName(SCHEMA)
                          .name(name)
                          .volumeType(VolumeType.EXTERNAL)
                          .storageLocation(location));
      case "iceberg_location" ->
          location ->
              repositories
                  .getTableRepository()
                  .validateExternalTableLocation(
                      CATALOG,
                      SCHEMA,
                      name,
                      NormalizedURL.from(location),
                      DataSourceFormat.ICEBERG);
      default -> throw new IllegalArgumentException(kind);
    };
  }

  private void createCatalog(String name, String storageRoot) {
    repositories
        .getCatalogRepository()
        .addCatalog(new CreateCatalog().name(name).storageRoot(storageRoot));
  }

  private void createSchema(String name, String storageRoot) {
    repositories
        .getSchemaRepository()
        .createSchema(new CreateSchema().catalogName(CATALOG).name(name).storageRoot(storageRoot));
  }

  private void createManaged(String kind) {
    if (kind.equals("model")) {
      createModel();
    } else {
      createStagingTable("staged");
    }
  }

  private void createStagingTable(String name) {
    repositories
        .getStagingTableRepository()
        .createStagingTable(
            new CreateStagingTable().catalogName(CATALOG).schemaName(SCHEMA).name(name),
            StorageLimits.Extent.MANAGED_DELTA_TABLE);
  }

  /** Stores an external table or volume at a location that a new one can't claim any more. */
  private void createStoredAt(String kind, String location) {
    String original = "s3://bucket/stored_before";
    create(kind).accept(original);
    String update =
        kind.equals("volume")
            ? "UPDATE VolumeInfoDAO SET storageLocation = :location WHERE storageLocation ="
                  + " :original"
            : "UPDATE TableInfoDAO SET url = :location WHERE url = :original";
    int updated =
        testDatabase
            .sessionFactory()
            .fromTransaction(
                session ->
                    session
                        .createMutationQuery(update)
                        .setParameter("location", location)
                        .setParameter("original", original)
                        .executeUpdate());
    assertThat(updated).isEqualTo(1);
  }

  private void createModel() {
    repositories
        .getModelRepository()
        .createRegisteredModel(
            new CreateRegisteredModel().catalogName(CATALOG).schemaName(SCHEMA).name("model"));
  }

  private static CreateTable table(String name, String location) {
    return new CreateTable()
        .catalogName(CATALOG)
        .schemaName(SCHEMA)
        .name(name)
        .tableType(TableType.EXTERNAL)
        .dataSourceFormat(DataSourceFormat.DELTA)
        .storageLocation(location)
        .columns(
            List.of(
                new ColumnInfo()
                    .name("id")
                    .typeText("int")
                    .typeName(ColumnTypeName.INT)
                    .typeJson(
                        "{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
                    .position(0)));
  }

  private static void assertManagedStorageOverlap(Runnable action) {
    assertThatThrownBy(action::run)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining("overlaps with managed storage.");
  }

  private static void assertPermissionDenied(Runnable action) {
    assertThatThrownBy(action::run)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
  }

  private static void assertInvalidArgument(Runnable action) {
    assertThatThrownBy(action::run)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining("overlaps with an existing");
  }
}
