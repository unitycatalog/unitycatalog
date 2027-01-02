package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.StorageCleanupTaskRepository;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.MetastoreDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.service.credential.StorageCredentialVendorImpl;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Supplier;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.hibernate.query.SelectionQuery;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Tests for ExternalLocationUtils including both unit tests for static helper methods and
 * integration tests that verify query generation with a real Hibernate session.
 */
public class ExternalLocationUtilsTest {

  @TempDir Path tempDir;

  @TempDatabase private TestDatabase testDatabase;
  private SessionFactory sessionFactory;
  private Session session;
  private ExternalLocationUtils externalLocationUtils;

  @BeforeEach
  public void setUp() {
    Properties properties = testDatabase.hibernateProperties();
    // A nested transaction cannot borrow a second connection while the caller is using this one.
    properties.setProperty("hibernate.connection.pool_size", "1");
    sessionFactory = testDatabase.openHibernateConfigurator(properties).getSessionFactory();
    session = sessionFactory.openSession();
    externalLocationUtils = new ExternalLocationUtils(sessionFactory, List.of());
  }

  @AfterEach
  public void tearDown() {
    if (session.getTransaction().isActive()) {
      session.getTransaction().rollback();
    }
    session.close();
  }

  /**
   * Helper method to validate that all URLs in the list produce the same expected parent paths.
   *
   * @param urls List of URLs to test
   * @param expectedResult Expected parent paths list
   */
  private UUID createCredential() {
    UUID id = UUID.randomUUID();
    CredentialDAO credential =
        CredentialDAO.builder()
            .id(id)
            .name("storage_" + id)
            .purpose(CredentialPurpose.STORAGE)
            .createdAt(new Date())
            .build();
    credential.setAwsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r"));
    session.persist(credential);
    return id;
  }

  private void validateGetParentPathsList(List<String> urls, List<String> expectedResult) {
    for (String url : urls) {
      List<String> parentPathsList =
          ExternalLocationUtils.getParentPathsList(NormalizedURL.from(url)).stream()
              .map(NormalizedURL::toString)
              .toList();
      assertThat(parentPathsList).containsExactlyElementsOf(expectedResult);
    }
  }

  @Test
  public void testStillCovers() {
    NormalizedURL current = NormalizedURL.from("s3://b/a");
    for (String covering : List.of("s3://b/a", "s3://b", "s3://b/")) {
      assertThat(ExternalLocationUtils.stillCovers(NormalizedURL.from(covering), current))
          .as(covering)
          .isTrue();
    }
    for (String notCovering :
        List.of("s3://b/a/c", "s3://b/ab", "s3://b/a-b", "s3://c/a", "s3://c", "gs://b/a")) {
      assertThat(ExternalLocationUtils.stillCovers(NormalizedURL.from(notCovering), current))
          .as(notCovering)
          .isFalse();
    }
    assertThat(
            ExternalLocationUtils.stillCovers(
                NormalizedURL.from("s3://b/a"), NormalizedURL.from("s3://b/ab")))
        .isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void azureSchemesShareOverlapAndCleanupReservations(String storedScheme) {
    session.beginTransaction();
    String stored = storedScheme + "://container@account.dfs.core.windows.net/warehouse/orders";
    String alias =
        (storedScheme.equals("abfs") ? "abfss" : "abfs")
            + "://container@account.dfs.core.windows.net/warehouse/orders";
    TableInfoDAO table =
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("MANAGED")
            .dataSourceFormat("ICEBERG")
            .registrationStorageRoot(stored.substring(0, stored.lastIndexOf('/')))
            .url(stored)
            .build();
    session.persist(table);
    for (String path :
        List.of(alias, alias + "/data", alias.substring(0, alias.lastIndexOf('/')))) {
      NormalizedURL location = NormalizedURL.from(path);
      assertThat(
              ExternalLocationUtils.<TableInfoDAO>getEntityDAOsWithURLOverlap(
                  session, location, SecurableType.TABLE, 1, true, true, true))
          .extracting(TableInfoDAO::getId)
          .containsExactly(table.getId());
      assertInvalidRegistrationOverlap(location);
    }
    assertThat(
            ExternalLocationUtils.stillCovers(
                NormalizedURL.from(stored), NormalizedURL.from(alias)))
        .isTrue();
    assertThat(
            ExternalLocationUtils.stillCovers(
                NormalizedURL.from(stored), NormalizedURL.from(alias + "/data")))
        .isTrue();
    assertThat(
            ExternalLocationUtils.stillCovers(
                NormalizedURL.from(stored), NormalizedURL.from(alias + "-sibling")))
        .isFalse();

    session.remove(table);
    StorageCleanupTaskDAO task =
        new StorageCleanupTaskRepository(sessionFactory)
            .create(session, ManagedResourceType.REGISTERED_TABLE, table.getId(), "orders", stored);
    for (boolean completed : List.of(false, true)) {
      if (completed) {
        task.setCompletedAt(new Date());
      }
      NormalizedURL location = NormalizedURL.from(alias);
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, location))
          .isEqualTo(!completed);
      assertInvalidRegistrationOverlap(location);
    }
    for (String path : List.of(alias + "-sibling", alias.replace("container@", "other@"))) {
      NormalizedURL location = NormalizedURL.from(path);
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, location)).isFalse();
      ExternalLocationUtils.validateNotOverlapWithRegisteredTables(session, location);
    }
  }

  private void assertInvalidRegistrationOverlap(NormalizedURL location) {
    assertThatThrownBy(
            () -> ExternalLocationUtils.validateNotOverlapWithRegisteredTables(session, location))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure).hasMessageContaining("overlaps a registered managed table");
            });
  }

  @ParameterizedTest
  @CsvSource({
    "table,abfs,orders%2Dcurrent",
    "table,abfss,%6frders-current",
    "volume,abfss,orders%2dcurrent",
    "model,abfs,orders-current%2Fdata",
    "staging,abfss,orders%2Dcurrent",
    "catalog,abfs,orders%2Dcurrent",
    "schema,abfss,orders%2Dcurrent",
    "location,abfs,orders%2Dcurrent",
    "pending,abfss,orders%2Dcurrent",
    "completed,abfs,orders%2Dcurrent"
  })
  public void registrationRejectsLegacyAzureStorageAliases(
      String kind, String scheme, String leaf) {
    session.beginTransaction();
    String root = "abfss://container@account.dfs.core.windows.net/warehouse";
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("warehouse")
            .url(root)
            .credentialId(createCredential())
            .build());
    UUID id = UUID.randomUUID();
    String stored = root.replace("abfss:", scheme + ":") + "/" + leaf;
    IdentifiableDAO occupied =
        switch (kind) {
          case "table" -> TableInfoDAO.builder().id(id).name("occupied").url(stored).build();
          case "volume" ->
              VolumeInfoDAO.builder()
                  .id(id)
                  .name("occupied")
                  .storageLocation(stored)
                  .createdAt(new Date())
                  .build();
          case "model" ->
              RegisteredModelInfoDAO.builder()
                  .id(id)
                  .name("occupied")
                  .url(stored)
                  .createdAt(new Date())
                  .build();
          case "staging" -> {
            StagingTableDAO staging =
                StagingTableDAO.builder().id(id).name("occupied").stagingLocation(stored).build();
            staging.setDefaultFields();
            yield staging;
          }
          case "catalog" ->
              CatalogInfoDAO.builder()
                  .id(id)
                  .name("occupied")
                  .storageLocation(stored)
                  .createdAt(new Date())
                  .build();
          case "schema" ->
              SchemaInfoDAO.builder()
                  .id(id)
                  .name("occupied")
                  .storageLocation(stored)
                  .createdAt(new Date())
                  .build();
          case "location" ->
              ExternalLocationDAO.builder()
                  .id(id)
                  .name("occupied")
                  .url(stored)
                  .credentialId(createCredential())
                  .build();
          default -> {
            StorageCleanupTaskDAO task =
                new StorageCleanupTaskRepository(sessionFactory)
                    .create(session, ManagedResourceType.REGISTERED_TABLE, id, "occupied", stored);
            if (kind.equals("completed")) {
              task.setCompletedAt(new Date());
            }
            yield task;
          }
        };
    session.persist(occupied);
    var parents =
        new RepositoryUtils.CatalogAndSchemaDao(
            CatalogInfoDAO.builder().id(UUID.randomUUID()).build(),
            SchemaInfoDAO.builder().id(UUID.randomUUID()).build());
    for (String path :
        List.of(
            root + "/orders-current",
            root + "/orders-current/data",
            root + "/orders-current/data/metadata/v1.metadata.json")) {
      assertThatThrownBy(
              () ->
                  ExternalLocationUtils.resolveRegistrationStorage(
                      session,
                      parents,
                      NormalizedURL.from(path),
                      Optional.empty(),
                      Optional.empty()))
          .isInstanceOfSatisfying(
              BaseException.class,
              failure -> assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
          .hasMessageContaining("storage alias");
    }
    assertThat(
            ExternalLocationUtils.resolveRegistrationStorage(
                    session,
                    parents,
                    NormalizedURL.from(root + "/orders-current-sibling"),
                    Optional.empty(),
                    Optional.empty())
                .location())
        .isEqualTo(NormalizedURL.from(root));
    assertThat(
            ExternalLocationUtils.resolveRegistrationStorage(
                    session,
                    parents,
                    NormalizedURL.from(root + "/orders%252Dcurrent"),
                    Optional.empty(),
                    Optional.empty())
                .location())
        .isEqualTo(NormalizedURL.from(root));
  }

  @ParameterizedTest
  @ValueSource(strings = {"case", "symlink"})
  public void localAliasesReserveRegisteredStorageAndCleanup(String kind) throws Exception {
    Path parent = Files.createDirectory(tempDir.resolve("CaseStorage"));
    Path directory = Files.createDirectory(parent.resolve("Orders"));
    Path aliasParent = tempDir.resolve(kind.equals("case") ? "casestorage" : "alias");
    if (kind.equals("case")) {
      assumeTrue(
          Files.exists(aliasParent) && Files.isSameFile(parent, aliasParent),
          "Requires a case-insensitive filesystem");
    } else {
      Files.createSymbolicLink(aliasParent, parent);
    }
    session.beginTransaction();
    TableInfoDAO table =
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("MANAGED")
            .dataSourceFormat("ICEBERG")
            .registrationStorageRoot(NormalizedURL.from(parent.toUri()).toString())
            .url(NormalizedURL.from(directory.toUri()).toString())
            .build();
    session.persist(table);
    String aliasName = kind.equals("case") ? "orders" : "Orders";
    List<NormalizedURL> aliases =
        List.of(
            NormalizedURL.from(aliasParent.resolve(aliasName).toUri()),
            NormalizedURL.from(aliasParent.resolve(aliasName + "/not-created/data").toUri()),
            NormalizedURL.from(aliasParent.toUri()));
    aliases.forEach(this::assertInvalidRegistrationOverlap);
    ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
        session, NormalizedURL.from(aliasParent.resolve("orders-sibling").toUri()));
    session.remove(table);
    StorageCleanupTaskDAO task =
        new StorageCleanupTaskRepository(sessionFactory)
            .create(
                session,
                ManagedResourceType.REGISTERED_TABLE,
                table.getId(),
                "orders",
                table.getUrl());
    aliases.forEach(this::assertInvalidRegistrationOverlap);
    aliases.forEach(
        alias ->
            assertPendingCleanupDenied(
                () -> externalLocationUtils.getMapResourceIdsForPath(session, alias)));
    task.setCompletedAt(new Date());
    aliases.forEach(this::assertInvalidRegistrationOverlap);
    aliases.forEach(
        alias ->
            assertPendingCleanupDenied(
                () -> externalLocationUtils.getMapResourceIdsForPath(session, alias)));
    Files.delete(directory);
    aliases.forEach(this::assertInvalidRegistrationOverlap);
  }

  @Test
  public void localStorageOverlapPreservesDistinctExistingDirectories() throws Exception {
    Path first = Files.createDirectory(tempDir.resolve("CasePath"));
    Path second = Files.createDirectories(tempDir.resolve("casepath"));
    assertThat(LocalStorageLocationValidator.storagePathsOverlap(first, second))
        .isEqualTo(Files.isSameFile(first, second));
    assertThat(
            LocalStorageLocationValidator.storagePathsOverlap(
                first, tempDir.resolve("unrelated/not-created")))
        .isFalse();
    assertThat(
            LocalStorageLocationValidator.storagePathsOverlap(
                tempDir.resolve("Missing/child"), tempDir.resolve("missing")))
        .isTrue();
  }

  @Test
  public void localStorageOverlapFailsClosedWhenIdentityCannotBeRead() throws Exception {
    Path unreadable = mock(Path.class);
    when(unreadable.toRealPath()).thenThrow(new IOException("Read failed"));
    assertThatThrownBy(() -> LocalStorageLocationValidator.storagePathsOverlap(unreadable, tempDir))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INTERNAL);
              assertThat(failure)
                  .hasMessageContaining("Cannot resolve local storage path")
                  .hasCauseInstanceOf(IOException.class);
            });
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "model"})
  public void registrationCannotContainDefaultAllocationStorage(String kind) {
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("warehouse")
            .url("s3://bucket")
            .credentialId(createCredential())
            .build());
    var parents =
        new RepositoryUtils.CatalogAndSchemaDao(
            CatalogInfoDAO.builder().id(UUID.randomUUID()).build(),
            SchemaInfoDAO.builder().id(UUID.randomUUID()).build());
    NormalizedURL root = NormalizedURL.from("s3://bucket/warehouse");
    Optional<NormalizedURL> tableRoot = kind.equals("table") ? Optional.of(root) : Optional.empty();
    Optional<NormalizedURL> modelRoot = kind.equals("model") ? Optional.of(root) : Optional.empty();
    for (String path : List.of("s3://bucket", root.toString(), root + "/__unitystorage")) {
      assertThatThrownBy(
              () ->
                  ExternalLocationUtils.resolveRegistrationStorage(
                      session, parents, NormalizedURL.from(path), tableRoot, modelRoot))
          .isInstanceOfSatisfying(
              BaseException.class,
              failure -> {
                assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                assertThat(failure)
                    .hasMessageContaining(
                        "must not contain or equal a shared managed storage directory");
              });
    }
    assertThat(
            ExternalLocationUtils.resolveRegistrationStorage(
                    session, parents, NormalizedURL.from(root + "/imported"), tableRoot, modelRoot)
                .location())
        .isEqualTo(NormalizedURL.from("s3://bucket"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"default", "catalog", "schema"})
  public void registrationReservesLocalSharedDirectoriesWithoutAllocationRows(String owner)
      throws Exception {
    session.beginTransaction();
    Path managedDirectory = Files.createDirectory(tempDir.resolve("__unitystorage"));
    NormalizedURL managedRoot = NormalizedURL.from(managedDirectory.toUri());
    CatalogInfoDAO catalog = CatalogInfoDAO.builder().id(UUID.randomUUID()).build();
    SchemaInfoDAO schema = SchemaInfoDAO.builder().id(UUID.randomUUID()).build();
    if (owner.equals("catalog")) {
      catalog.setStorageLocation(managedRoot.toString());
    } else if (owner.equals("schema")) {
      schema.setStorageLocation(managedRoot.toString());
    }
    var parents = new RepositoryUtils.CatalogAndSchemaDao(catalog, schema);
    Optional<NormalizedURL> defaultRoot =
        owner.equals("default")
            ? Optional.of(NormalizedURL.from(tempDir.toUri()))
            : Optional.empty();
    for (String segment : List.of("tables", "volumes", "models", "catalogs", "schemas")) {
      Path reserved = Files.createDirectory(managedDirectory.resolve(segment));
      Path alias =
          Files.createDirectories(managedDirectory.resolve(segment.toUpperCase(Locale.ROOT)));
      for (Path spelling : List.of(reserved, alias)) {
        boolean isReserved = Files.isSameFile(reserved, spelling);
        for (Path path : List.of(spelling, spelling.resolve("child"))) {
          if (isReserved) {
            assertThatThrownBy(
                    () ->
                        ExternalLocationUtils.resolveRegistrationStorage(
                            session,
                            parents,
                            NormalizedURL.from(path.toUri()),
                            defaultRoot,
                            Optional.empty()))
                .isInstanceOfSatisfying(
                    BaseException.class,
                    failure -> {
                      assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                      assertThat(failure).hasMessageContaining("shared managed storage directory");
                    });
          } else {
            assertThat(
                    ExternalLocationUtils.resolveRegistrationStorage(
                            session,
                            parents,
                            NormalizedURL.from(path.toUri()),
                            defaultRoot,
                            Optional.empty())
                        .location())
                .isEqualTo(managedRoot);
          }
        }
      }
    }
    assertThat(
            ExternalLocationUtils.resolveRegistrationStorage(
                    session,
                    parents,
                    NormalizedURL.from(managedDirectory.resolve("tables-sibling").toUri()),
                    defaultRoot,
                    Optional.empty())
                .location())
        .isEqualTo(managedRoot);
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "model"})
  public void registrationRejectsCaseAliasesOfDefaultAllocationStorage(String kind)
      throws Exception {
    Path managedDirectory = Files.createDirectory(tempDir.resolve("__unitystorage"));
    Path alias = tempDir.resolve("__UNITYSTORAGE");
    assumeTrue(
        Files.exists(alias) && Files.isSameFile(managedDirectory, alias),
        "Requires a case-insensitive filesystem");
    session.beginTransaction();
    var parents =
        new RepositoryUtils.CatalogAndSchemaDao(
            CatalogInfoDAO.builder().id(UUID.randomUUID()).build(),
            SchemaInfoDAO.builder().id(UUID.randomUUID()).build());
    NormalizedURL root = NormalizedURL.from(tempDir.toUri());
    Optional<NormalizedURL> tableRoot = kind.equals("table") ? Optional.of(root) : Optional.empty();
    Optional<NormalizedURL> modelRoot = kind.equals("model") ? Optional.of(root) : Optional.empty();
    for (Path path : List.of(alias, alias.resolve("child"))) {
      assertThatThrownBy(
              () ->
                  ExternalLocationUtils.resolveRegistrationStorage(
                      session, parents, NormalizedURL.from(path.toUri()), tableRoot, modelRoot))
          .isInstanceOfSatisfying(
              BaseException.class,
              failure -> {
                assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                assertThat(failure).hasMessageContaining("shared managed storage directory");
              });
    }
  }

  @ParameterizedTest
  @MethodSource("io.unitycatalog.server.persist.utils.RepositoryUtilsTest#lockAcquisitionFailures")
  @SuppressWarnings("unchecked")
  public void storageLockFailureIsRetryable(RuntimeException lockFailure) {
    Session lockedSession = mock();
    SelectionQuery<MetastoreDAO> query = mock(SelectionQuery.class, RETURNS_SELF);
    when(lockedSession.createSelectionQuery("FROM MetastoreDAO ORDER BY id", MetastoreDAO.class))
        .thenReturn(query);
    when(query.getSingleResultOrNull()).thenThrow(lockFailure);
    assertThatThrownBy(() -> ExternalLocationUtils.lockStorageAllocation(lockedSession))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE);
              assertThat(failure.getErrorCode().getHttpStatus().code()).isEqualTo(503);
              assertThat(failure)
                  .hasCause(lockFailure)
                  .hasMessage(
                      "Concurrent modification in progress on managed storage; retry the request.");
            });
  }

  @Test
  public void storageLockUsesOneDeterministicRowAndRequiresInitialization() {
    session.beginTransaction();
    assertThatThrownBy(() -> ExternalLocationUtils.lockStorageAllocation(session))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
              assertThat(e).hasMessageContaining("metastore must be initialized");
            });
    session.persist(MetastoreDAO.builder().id(UUID.randomUUID()).build());
    session.persist(MetastoreDAO.builder().id(UUID.randomUUID()).build());
    session.flush();
    ExternalLocationUtils.lockStorageAllocation(session);
    session.getTransaction().rollback();
  }

  @Test
  public void testPendingCleanupIsRejectedBeforePathFallback() {
    session.beginTransaction();
    ExternalLocationDAO externalLocation =
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url("s3://bucket/external")
            .credentialId(createCredential())
            .build();
    session.persist(externalLocation);
    StorageCleanupTaskDAO task = createCleanupTask("s3://bucket/external/deleted");
    session.getTransaction().commit();

    for (String path :
        List.of(
            externalLocation.getUrl(),
            task.getStorageLocation(),
            task.getStorageLocation() + "/data")) {
      NormalizedURL url = NormalizedURL.from(path);
      assertPendingCleanupDenied(() -> externalLocationUtils.getMapResourceIdsForPath(url));
    }
    assertThat(
            externalLocationUtils.getMapResourceIdsForPath(
                NormalizedURL.from("s3://bucket/external/active")))
        .containsOnlyKeys(SecurableType.EXTERNAL_LOCATION)
        .containsEntry(SecurableType.EXTERNAL_LOCATION, externalLocation.getId());

    session.beginTransaction();
    session.remove(task);
    session.getTransaction().commit();
    NormalizedURL releasedPath = NormalizedURL.from(task.getStorageLocation());
    assertThat(externalLocationUtils.getMapResourceIdsForPath(releasedPath))
        .containsOnlyKeys(SecurableType.EXTERNAL_LOCATION)
        .containsEntry(SecurableType.EXTERNAL_LOCATION, externalLocation.getId());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://container@account.dfs.core.windows.net",
        "abfss://container@account.dfs.core.windows.net"
      })
  public void testPathAccessRejectsManagedStorageNotOwnedByDataSecurable(String bucket) {
    String external = bucket + "/external";
    String root = external + "/root";
    UUID catalogId = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    String catalogLocation = root + "/__unitystorage/catalogs/" + catalogId;
    String schemaLocation = root + "/__unitystorage/schemas/" + schemaId;
    String staging = schemaLocation + "/tables/" + UUID.randomUUID();
    String table = catalogLocation + "/tables/" + UUID.randomUUID();
    // Roots that hold only a catalog or only a schema, so only that row's check denies them.
    String catalogOnlyRoot = external + "/catalogroot";
    String catalogOnlyLocation = catalogOnlyRoot + "/__unitystorage/catalogs/" + UUID.randomUUID();
    String schemaOnlyRoot = external + "/schemaroot";
    String schemaOnlyLocation = schemaOnlyRoot + "/__unitystorage/schemas/" + UUID.randomUUID();
    String orphanRoot = external + "/orphan";
    String orphanStaging = orphanRoot + "/tables/" + UUID.randomUUID();
    // Committed rows outlive their table; older staging locations sit outside __unitystorage.
    UUID droppedId = UUID.randomUUID();
    String droppedStaging = external + "/dropped/" + droppedId;
    UUID liveId = UUID.randomUUID();
    String liveStaging = external + "/live/" + liveId;
    UUID cleanedId = UUID.randomUUID();
    String cleanedStaging = external + "/cleaned/" + cleanedId;
    // Nested so `%2E%2E` stays under the location and does not decode onto a cleanup reservation.
    String externalTable = external + "/ext/ext_table";
    // A location stored with an escape, found through its decoded path.
    String escapedRoot = external + "/escaped";
    String escapedStaging = external + "/%65scaped/tables/" + UUID.randomUUID();
    // A managed table under a storage root stored with an escape that decoding removes. Azure
    // refuses such a stored spelling before this check, so the table is on S3 for every scheme.
    String escapedTable =
        "s3://bucket/external/a%2Ab/__unitystorage/catalogs/" + catalogId + "/tables/t";
    UUID localCatalogId = UUID.randomUUID();
    // Azure reads the container decoded, so an escaped container names the same storage.
    String escapedBucket = bucket.replace("://c", "://%63");
    UUID hostCatalogId = UUID.randomUUID();
    String localRoot = NormalizedURL.from(tempDir.toUri().toString()).toString();
    String localManagedRoot = localRoot + "/local-tables";
    String localManagedTable = localManagedRoot + "/local-managed-table";
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url(external)
            .credentialId(createCredential())
            .build());
    Map<String, UUID> catalogs =
        Map.of(
            catalogLocation,
            catalogId,
            catalogOnlyLocation,
            UUID.randomUUID(),
            localRoot + "/__unitystorage/catalogs/" + localCatalogId,
            localCatalogId,
            escapedBucket + "/external/hostroot/__unitystorage/catalogs/" + hostCatalogId,
            hostCatalogId);
    catalogs.forEach(
        (location, id) ->
            session.persist(
                CatalogInfoDAO.builder()
                    .id(id)
                    .name("cat_" + id)
                    .storageLocation(location)
                    .createdAt(new Date())
                    .build()));
    for (String location : List.of(schemaLocation, schemaOnlyLocation)) {
      session.persist(
          SchemaInfoDAO.builder()
              .id(location.equals(schemaLocation) ? schemaId : UUID.randomUUID())
              .catalogId(catalogId)
              .name("sch_" + UUID.randomUUID())
              .storageLocation(location)
              .createdAt(new Date())
              .build());
    }
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .schemaId(schemaId)
            .name("managed")
            .type("MANAGED")
            .dataSourceFormat("DELTA")
            .url(table)
            .createdAt(new Date())
            .build());
    session.persist(
        TableInfoDAO.builder()
            .id(liveId)
            .schemaId(schemaId)
            .name("live")
            .type("MANAGED")
            .dataSourceFormat("DELTA")
            .url(liveStaging)
            .createdAt(new Date())
            .build());
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .schemaId(schemaId)
            .name("escaped")
            .type("MANAGED")
            .dataSourceFormat("DELTA")
            .url(escapedTable)
            .createdAt(new Date())
            .build());
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .schemaId(schemaId)
            .name("external_table")
            .type("EXTERNAL")
            .dataSourceFormat("DELTA")
            .url(externalTable)
            .createdAt(new Date())
            .build());
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .schemaId(schemaId)
            .name("local_managed")
            .type("MANAGED")
            .dataSourceFormat("DELTA")
            .url(localManagedTable)
            .createdAt(new Date())
            .build());
    Map<String, UUID> stagingRows =
        Map.of(
            staging,
            UUID.randomUUID(),
            orphanStaging,
            UUID.randomUUID(),
            escapedStaging,
            UUID.randomUUID(),
            droppedStaging,
            droppedId,
            liveStaging,
            liveId,
            cleanedStaging,
            cleanedId);
    stagingRows.forEach(
        (location, id) -> {
          StagingTableDAO stagingTable =
              StagingTableDAO.builder()
                  .id(id)
                  .schemaId(schemaId)
                  .name("staging")
                  .stagingLocation(location)
                  .build();
          stagingTable.setDefaultFields();
          stagingTable.setStageCommitted(
              id.equals(droppedId) || id.equals(liveId) || id.equals(cleanedId));
          session.persist(stagingTable);
        });
    new StorageCleanupTaskRepository(sessionFactory)
        .create(session, ManagedResourceType.TABLE, droppedId, "dropped", droppedStaging);
    session.getTransaction().commit();

    for (String path :
        List.of(
            root,
            catalogLocation,
            catalogLocation + "/tables",
            schemaLocation,
            staging,
            staging + "/_delta_log",
            root + "/__unitystorage",
            // Above a catalog or a schema only, outside __unitystorage.
            catalogOnlyRoot,
            schemaOnlyRoot,
            // Escaped spellings that the credential scope decodes into managed storage.
            root + "/%5F%5Funitystorage",
            root + "/%5F%5Funitystorage/catalogs/" + catalogId,
            external + "/empty/%5F%5Funitystorage",
            external + "/catalogr%6Fot",
            external + "/schemar%6Fot",
            external + "/%6Frphan",
            // Above, at, and under staging locations whose table is not live.
            orphanRoot,
            orphanStaging,
            orphanStaging + "/_delta_log",
            escapedRoot,
            escapedRoot + "/tables",
            // Above a live table's staging location, also through an escape.
            external + "/live",
            external + "/l%69ve",
            // Live managed tables, including a table stored with an escape.
            table,
            table + "/_delta_log",
            liveStaging,
            liveStaging + "/_delta_log",
            escapedTable,
            escapedTable + "/_delta_log",
            // Above a catalog through the other spelling of its container.
            external + "/hostroot",
            escapedBucket + "/external/catalogroot",
            // The decoded spelling of a table location stored with an escape.
            escapedTable.replace("%2A", "*"),
            // An escaped dot segment that leads out of the owning table.
            liveStaging + "/%2E%2E",
            // An escaped dot segment that leads out of an external table.
            externalTable + "/%2E%2E",
            // A local managed table outside __unitystorage, at, under, above, and escaped.
            localManagedRoot,
            localManagedTable,
            localManagedTable + "/_delta_log",
            localRoot + "/local%2Dtables/local-managed-table",
            // Local file paths are checked by their decoded path too.
            localRoot,
            localRoot + "/%5F%5Funitystorage",
            localRoot + "/%5F%5Funitystorage/catalogs/" + localCatalogId)) {
      assertThatThrownBy(() -> externalLocationUtils.validatePathAccess(NormalizedURL.from(path)))
          .as(path)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
          .hasMessage(
              "Input path '"
                  + NormalizedURL.from(path)
                  + "' is not accessible through an external location.");
    }
    // Dropped managed tables stay covered by their cleanup reservation.
    for (String path :
        List.of(external + "/dropped", droppedStaging, droppedStaging + "/_delta_log")) {
      assertPendingCleanupDenied(
          () -> externalLocationUtils.validatePathAccess(NormalizedURL.from(path)));
    }
    // External tables keep their path-credential ownership checks, committed staging rows alone
    // are no longer scanned, and the rest of the location stays open: a storage root outside its
    // managed directory, and names that only contain __unitystorage.
    for (String path :
        List.of(
            externalTable,
            externalTable + "/_delta_log",
            cleanedStaging,
            external + "/other",
            root + "/other",
            root + "/not__unitystorage",
            root + "/__unitystorage_backup/x",
            localRoot + "/other")) {
      externalLocationUtils.validatePathAccess(NormalizedURL.from(path));
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://container@account.dfs.core.windows.net",
        "abfss://container@account.dfs.core.windows.net"
      })
  public void testPathAccessRejectsModelUnderDefaultModelsRoot(String bucket) {
    // With no catalog or schema storage, a model lives under the server's default models root,
    // which no catalog, schema or staging row records.
    String external = bucket + "/external";
    String modelsRoot = external + "/models-root";
    UUID schemaId = UUID.randomUUID();
    String model = modelsRoot + "/__unitystorage/models/" + UUID.randomUUID();
    String version = model + "/versions/" + UUID.randomUUID();
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url(external)
            .credentialId(createCredential())
            .build());
    session.persist(
        RegisteredModelInfoDAO.builder()
            .id(UUID.randomUUID())
            .schemaId(schemaId)
            .name("model")
            .url(model)
            .createdAt(new Date())
            .build());
    session.getTransaction().commit();

    // Escaped spellings of the models root that the credential scope decodes to a parent of the
    // model.
    for (String path : List.of(external + "/%6Dodels-root", external + "/models%2Droot")) {
      assertThatThrownBy(() -> externalLocationUtils.validatePathAccess(NormalizedURL.from(path)))
          .as(path)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
          .hasMessage(
              "Input path '"
                  + NormalizedURL.from(path)
                  + "' is not accessible through an external location.");
    }
    // The model owns its own paths, including its versions, and the rest of the root stays open.
    for (String path :
        List.of(
            model,
            version,
            version + "/model.pkl",
            modelsRoot + "/other",
            external + "/%6Dodels-root/other")) {
      externalLocationUtils.validatePathAccess(NormalizedURL.from(path));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket", "gs://bucket"})
  public void testPathAccessRejectsLiteralKeysOfStoredDotSegments(String bucket) {
    // S3 and GCS keys have no '..' semantics: the catalog's keys stay under external/a/ even though
    // its decoded path collapses to external/b/.
    String external = bucket + "/external";
    String catalogLocation = external + "/a/%2E%2E/b/__unitystorage/catalogs/" + UUID.randomUUID();
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url(external)
            .credentialId(createCredential())
            .build());
    session.persist(
        CatalogInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("dotted")
            .storageLocation(catalogLocation)
            .createdAt(new Date())
            .build());
    // The candidate query leaves this catalog out, because its bucket is not the requested one. Its
    // literal key is under external/c.
    session.persist(
        CatalogInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("other_bucket")
            .storageLocation(
                bucket + "2/external/c/%2E%2E/d/__unitystorage/catalogs/" + UUID.randomUUID())
            .createdAt(new Date())
            .build());
    // A query or a fragment right after the bucket leaves the bucket root as the location.
    for (String root : List.of(bucket + "3?x=1", bucket + "4#f")) {
      session.persist(
          CatalogInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("catalog_" + UUID.randomUUID())
              .storageLocation(root + "/__unitystorage/catalogs/" + UUID.randomUUID())
              .createdAt(new Date())
              .build());
    }
    session.getTransaction().commit();

    // An escaped spelling of external/a gets a credential scope that covers the catalog's keys. The
    // credential vendors also strip leading slashes, so an encoded one (%2F) reaches the same key.
    // With an encoded trailing slash, an S3 credential can still list the names under external/a/.
    for (String path :
        List.of(
            external + "/a",
            external + "/%61",
            external + "/%61/%2E%2E",
            external + "/%61%2F",
            bucket + "/%2Fexternal/%61",
            bucket + "3/data",
            bucket + "4/data")) {
      assertThatThrownBy(() -> externalLocationUtils.validatePathAccess(NormalizedURL.from(path)))
          .as(path)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
          .hasMessage(
              "Input path '"
                  + NormalizedURL.from(path)
                  + "' is not accessible through an external location.");
    }
    // Siblings that share only a name prefix, and other folders, stay reachable, also with an
    // encoded trailing slash.
    for (String path :
        List.of(external + "/%61b", external + "/ab", external + "/c", external + "/%61b%2F")) {
      assertThatCode(() -> externalLocationUtils.validatePathAccess(NormalizedURL.from(path)))
          .as(path)
          .doesNotThrowAnyException();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket", "gs://bucket"})
  public void externalStorageCannotReachManagedStorageThroughAnotherSpelling(String bucket) {
    String external = bucket + "/external";
    String managed = external + "/a/%2E%2E/b/__unitystorage/catalogs/" + UUID.randomUUID();
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url(external)
            .credentialId(createCredential())
            .build());
    // The keys of these catalogs are under external/a/ and external/d/.
    for (String location :
        List.of(managed, external + "/%64/%2E%2E/e/__unitystorage/catalogs/" + UUID.randomUUID())) {
      session.persist(
          CatalogInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("catalog_" + UUID.randomUUID())
              .storageLocation(location)
              .createdAt(new Date())
              .build());
    }
    session.getTransaction().commit();
    CloudCredentialVendor cloudVendor = mock();
    when(cloudVendor.vendCredential(any())).thenAnswer(call -> new TemporaryCredentials());
    StorageCredentialVendor vendor =
        new StorageCredentialVendorImpl(
            cloudVendor, externalLocationUtils, mock(ServerProperties.class));

    List<String> overlapping = List.of("/%61", "/%61/%2E%2E", "/%61%2F", "/d");
    List<String> disjoint = List.of("/%61b", "/ab", "/c", "/c%20d");
    // A new external table or volume cannot claim the catalogs' keys.
    session.beginTransaction();
    for (String path : overlapping) {
      NormalizedURL url = NormalizedURL.from(external + path);
      assertManagedStorageOverlap(
          url,
          ErrorCode.INVALID_ARGUMENT,
          () -> externalLocationUtils.validateExternalStorageAvailable(session, url));
    }
    for (String path : disjoint) {
      externalLocationUtils.validateExternalStorageAvailable(
          session, NormalizedURL.from(external + path));
    }
    session.getTransaction().commit();

    // One that is already stored gets no client credential for them.
    for (String path : overlapping) {
      NormalizedURL url = NormalizedURL.from(external + path);
      assertManagedStorageOverlap(
          url,
          ErrorCode.PERMISSION_DENIED,
          () -> vendor.vendCredential(url, CredentialContext.READ_ONLY, CredentialUse.CLIENT));
    }
    verifyNoInteractions(cloudVendor);
    for (String path : disjoint) {
      vendor.vendCredential(
          NormalizedURL.from(external + path), CredentialContext.READ_ONLY, CredentialUse.CLIENT);
    }
    // Managed tables and the server's own requests are not affected.
    vendor.vendCredential(
        NormalizedURL.from(managed + "/tables/" + UUID.randomUUID()),
        CredentialContext.READ_ONLY,
        CredentialUse.CLIENT);
    vendor.vendCredential(
        NormalizedURL.from(external + "/%61"), CredentialContext.READ_ONLY, CredentialUse.SERVER);
  }

  @ParameterizedTest
  @CsvSource({
    "external/%61,external/a,true",
    "external/%61,external/a/data,false",
    "external/a,external/%61,true",
    "external/a,external,false",
    "external/%61,external,false",
    "external/%61,external/ab,false",
    "external/a,external/%61b,false"
  })
  public void azureExternalStorageCannotReachManagedStorageThroughAnotherSpelling(
      String storageRoot, String path, boolean isAlias) {
    String account = "://container@account.dfs.core.windows.net/";
    session.beginTransaction();
    session.persist(
        CatalogInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("catalog")
            .storageLocation(
                "abfss" + account + storageRoot + "/__unitystorage/catalogs/" + UUID.randomUUID())
            .createdAt(new Date())
            .build());
    session.getTransaction().commit();
    for (String scheme : List.of("abfs", "abfss")) {
      NormalizedURL url = NormalizedURL.from(scheme + account + path);
      if (isAlias) {
        session.beginTransaction();
        assertManagedStorageOverlap(
            url,
            ErrorCode.INVALID_ARGUMENT,
            () -> externalLocationUtils.validateExternalStorageAvailable(session, url));
        session.getTransaction().commit();
        assertManagedStorageOverlap(
            url,
            ErrorCode.PERMISSION_DENIED,
            () -> externalLocationUtils.getClientCredentialForPath(url));
      } else {
        assertThat(externalLocationUtils.getClientCredentialForPath(url)).isEmpty();
      }
    }
  }

  /**
   * Azure resolves dot segments, unlike S3 and GCS, and local paths are not checked for aliases.
   */
  @ParameterizedTest
  @CsvSource({
    "abfs://container@account.dfs.core.windows.net,a/%2E%2E/b,%61",
    "abfss://container@account.dfs.core.windows.net,a/%2E%2E/b,%61",
    "file:///tmp,%61,a"
  })
  public void literalKeysOfManagedStorageAreNotComparedOnAzureOrLocalPaths(
      String root, String storageRoot, String path) {
    session.beginTransaction();
    session.persist(
        CatalogInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("catalog")
            .storageLocation(
                root + "/external/" + storageRoot + "/__unitystorage/catalogs/" + UUID.randomUUID())
            .createdAt(new Date())
            .build());
    session.getTransaction().commit();
    NormalizedURL url = NormalizedURL.from(root + "/external/" + path);

    session.beginTransaction();
    externalLocationUtils.validateExternalStorageAvailable(session, url);
    session.getTransaction().commit();
    assertThat(externalLocationUtils.getClientCredentialForPath(url)).isEmpty();
  }

  /** The alias check shares the transaction of the lookup, and reads only possible aliases. */
  @ParameterizedTest
  @ValueSource(
      strings = {"s3://bucket", "gs://bucket", "abfss://container@account.dfs.core.windows.net"})
  public void clientCredentialLookupReadsOnlyPossibleAliasesInOneTransaction(String bucket) {
    // The other bucket's name starts with this one's.
    String otherBucket =
        bucket.startsWith("abfss")
            ? "abfss://container@account.dfs.core.windows.net2"
            : bucket + "2";
    String id = "/__unitystorage/catalogs/" + UUID.randomUUID();
    String plain = bucket + "/plain" + id;
    String escaped = bucket + "/%65scaped" + id;
    String otherPlain = otherBucket + "/plain" + id;
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url(bucket + "/external")
            .credentialId(createCredential())
            .build());
    for (String location : List.of(plain, escaped, otherPlain)) {
      session.persist(
          CatalogInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("catalog_" + UUID.randomUUID())
              .storageLocation(location)
              .createdAt(new Date())
              .build());
    }
    session.getTransaction().commit();
    NormalizedURL plainPath = NormalizedURL.from(bucket + "/external/t");
    NormalizedURL escapedPath = NormalizedURL.from(bucket + "/external/%74");
    Statistics statistics = sessionFactory.getStatistics();
    statistics.setStatisticsEnabled(true);

    for (NormalizedURL path : List.of(plainPath, escapedPath)) {
      try (MockedStatic<NormalizedURL> urls =
          mockStatic(NormalizedURL.class, Mockito.CALLS_REAL_METHODS)) {
        for (Supplier<Optional<ExternalLocationUtils.LocationCredential>> lookup :
            List.<Supplier<Optional<ExternalLocationUtils.LocationCredential>>>of(
                () -> externalLocationUtils.getClientCredentialForPath(path),
                () -> externalLocationUtils.getPathAccessCredential(path))) {
          statistics.clear();
          assertThat(lookup.get()).isPresent();
          assertThat(statistics.getTransactionCount()).isEqualTo(1);
        }
        urls.verify(() -> NormalizedURL.from(escaped), atLeastOnce());
        urls.verify(() -> NormalizedURL.from(plain), never());
        urls.verify(() -> NormalizedURL.from(otherPlain), never());
      }
    }

    // The tables that can be large have no index on the location, so a plain one skips them, and
    // reads only the managed tables that are outside managed storage as written.
    statistics.clear();
    externalLocationUtils.getClientCredentialForPath(plainPath);
    assertThat(statistics.getQueries())
        .noneMatch(
            query -> query.contains("StagingTableDAO") || query.contains("RegisteredModelInfoDAO"))
        .filteredOn(query -> query.contains("TableInfoDAO"))
        .singleElement()
        .asString()
        .contains("type='MANAGED'", "url NOT LIKE '%!_!_unitystorage%'");
  }

  /** An escaped location is also compared with plain stored ones, which SQL narrows down. */
  @ParameterizedTest
  @CsvSource({
    "s3://bucket/%61,s3://bucket/a,true",
    "s3://bucket/%61,s3://bucket/a/t,true",
    "s3://bucket/%61/t%20x,s3://bucket/a,true",
    "s3://bucket/%61,s3://bucket/ab,false",
    "s3://bucket/%61,s3://bucket2/a,false",
    "gs://bucket/%61/%2E%2E/b,gs://bucket/a,true",
    "gs://bucket/a/%2E%2E/b,gs://bucket/b,true",
    "gs://bucket/a/%2E%2E/b,gs://bucket/c,false",
    "abfs://c@account.dfs.core.windows.net/%61,abfss://c@account.dfs.core.windows.net/a/t,true",
    "abfs://c@account.dfs.core.windows.net/%61/t,abfss://c@account.dfs.core.windows.net/a,true",
    "abfs://c@account.dfs.core.windows.net/%61,abfss://c@account.dfs.core.windows.net/ab,false"
  })
  public void escapedLocationIsComparedWithPlainManagedTables(
      String location, String tableLocation, boolean isOverlap) {
    session.beginTransaction();
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("MANAGED")
            .url(tableLocation)
            .build());
    session.getTransaction().commit();
    NormalizedURL url = NormalizedURL.from(location);
    if (isOverlap) {
      assertManagedStorageOverlap(
          url,
          ErrorCode.PERMISSION_DENIED,
          () -> externalLocationUtils.getClientCredentialForPath(url));
    } else {
      assertThat(externalLocationUtils.getClientCredentialForPath(url)).isEmpty();
    }
  }

  /** The default storage roots are in no catalog or schema row, so they are compared themselves. */
  @Test
  public void clientCredentialIsRefusedForAnAliasOfADefaultStorageRoot() {
    ExternalLocationUtils utils =
        new ExternalLocationUtils(
            sessionFactory, List.of(NormalizedURL.from("s3://bucket/%74ables")));
    NormalizedURL alias = NormalizedURL.from("s3://bucket/tables");
    assertManagedStorageOverlap(
        alias, ErrorCode.PERMISSION_DENIED, () -> utils.getClientCredentialForPath(alias));
    assertThat(utils.getClientCredentialForPath(NormalizedURL.from("s3://bucket/tables/files")))
        .isEmpty();
  }

  /** An Azure host names its account in any case, but a container or a path does not. */
  @ParameterizedTest
  @CsvSource({"account,ACCOUNT", "ACCOUNT,account", "Account,aCCOUNT"})
  public void azureHostIsComparedInAnyCase(String requestedAccount, String storedAccount) {
    String requested = "abfs://c@" + requestedAccount + ".dfs.core.windows.net";
    String stored = "abfss://c@" + storedAccount + ".dfs.core.windows.net";
    session.beginTransaction();
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("MANAGED")
            .url(stored + "/data/a")
            .build());
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("location")
            .url(stored + "/files")
            .credentialId(createCredential())
            .build());
    for (String path : List.of("/data/a", "/data/a/t", "/data", "")) {
      NormalizedURL url = NormalizedURL.from(requested + path);
      assertManagedStorageOverlap(
          url,
          ErrorCode.INVALID_ARGUMENT,
          () -> externalLocationUtils.validateExternalStorageAvailable(session, url));
    }
    for (String other :
        List.of(
            requested + "/data/ab",
            requested + "/Data/a",
            requested.replace("c@", "C@") + "/data/a",
            requested.replace(".dfs", "2.dfs") + "/data/a")) {
      externalLocationUtils.validateExternalStorageAvailable(session, NormalizedURL.from(other));
    }
    session.getTransaction().commit();

    assertThatThrownBy(
            () ->
                externalLocationUtils.getExternalLocationCredentialForPath(
                    NormalizedURL.from(requested + "/files/t")))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    assertThat(
            externalLocationUtils.getExternalLocationCredentialForPath(
                NormalizedURL.from(requested + "/Files/t")))
        .isEmpty();
  }

  /** Earlier releases stored locations that NormalizedURL now writes differently. */
  @ParameterizedTest
  @ValueSource(strings = {"/data/a/", "/data//a", "/data/./a", "/data/x/../a"})
  public void storedLocationThatIsNotNormalizedIsCompared(String stored) {
    for (String bucket :
        List.of("s3://bucket", "gs://bucket", "abfss://c@account.dfs.core.windows.net")) {
      session.beginTransaction();
      session.persist(
          TableInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("orders_" + UUID.randomUUID())
              .type("MANAGED")
              .url(bucket + stored)
              .build());
      for (String path : List.of("/data/a", "/data/a/t", "/data")) {
        NormalizedURL url = NormalizedURL.from(bucket + path);
        assertManagedStorageOverlap(
            url,
            ErrorCode.INVALID_ARGUMENT,
            () -> externalLocationUtils.validateExternalStorageAvailable(session, url));
      }
      externalLocationUtils.validateExternalStorageAvailable(
          session, NormalizedURL.from(bucket + "/data/ab"));
      session.getTransaction().commit();
    }
  }

  /** A managed table registered outside catalog and schema locations is managed storage too. */
  @ParameterizedTest
  @CsvSource({
    "s3://bucket,/ext/%61",
    "s3://bucket,/ext/a/",
    "gs://bucket,/ext/%61",
    "abfss://c@account.dfs.core.windows.net,/ext/%61"
  })
  public void plainPathCannotReachRegisteredTableStoredInAnotherSpelling(
      String bucket, String stored) {
    session.beginTransaction();
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("registered")
            .type("MANAGED")
            .url(bucket + stored)
            .build());
    session.getTransaction().commit();

    for (String path : List.of("/ext/a", "/ext/a/t")) {
      NormalizedURL url = NormalizedURL.from(bucket + path);
      assertManagedStorageOverlap(
          url,
          ErrorCode.PERMISSION_DENIED,
          () -> externalLocationUtils.getClientCredentialForPath(url));
    }
    assertThat(
            externalLocationUtils.getClientCredentialForPath(
                NormalizedURL.from(bucket + "/ext/ab")))
        .isEmpty();
  }

  /**
   * A location that an earlier release stored in a form that is not normalized is still the
   * resource that its own paths, and the paths above it, belong to.
   */
  @ParameterizedTest
  @CsvSource({"/data/a/,/files/f/", "/data//a,/files//f", "/data/./a,/files/./f"})
  public void azurePathOfLocationStoredInAnotherFormIsAccepted(String table, String location) {
    String root = "abfss://c@account.dfs.core.windows.net";
    session.beginTransaction();
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("EXTERNAL")
            .url(root + table)
            .build());
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("location")
            .url(root + location)
            .credentialId(createCredential())
            .build());
    session.getTransaction().commit();
    for (String path :
        List.of("/data", "/data/a", "/data/a/t", "/files", "/files/f", "/files/f/t")) {
      NormalizedURL url = NormalizedURL.from(root + path);
      assertThatCode(() -> externalLocationUtils.validatePathAccess(url))
          .as(path)
          .doesNotThrowAnyException();
      assertThatCode(() -> externalLocationUtils.getExternalLocationCredentialForPath(url))
          .as(path)
          .doesNotThrowAnyException();
    }
    // Another spelling of the same storage is still refused.
    for (String path : List.of("/data/%61", "/data/%61/t", "/files/%66/t")) {
      NormalizedURL url = NormalizedURL.from(root + path);
      assertThatThrownBy(() -> externalLocationUtils.validatePathAccess(url))
          .as(path)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    }
  }

  /** Credentials leave out a query or a fragment, so the catalog's files are under data/a. */
  @ParameterizedTest
  @CsvSource({
    "s3://bucket,?x=1",
    "s3://bucket,#x",
    "gs://bucket,?x=1",
    "gs://bucket,#x",
    "abfss://c@account.dfs.core.windows.net,?x=1",
    "abfss://c@account.dfs.core.windows.net,#x"
  })
  public void plainPathCannotReachManagedStorageStoredWithQueryOrFragment(
      String bucket, String suffix) {
    session.beginTransaction();
    session.persist(
        CatalogInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("catalog")
            .storageLocation(
                bucket + "/data/a" + suffix + "/__unitystorage/catalogs/" + UUID.randomUUID())
            .createdAt(new Date())
            .build());
    session.getTransaction().commit();

    NormalizedURL url = NormalizedURL.from(bucket + "/data/a/t");
    session.beginTransaction();
    assertManagedStorageOverlap(
        url,
        ErrorCode.INVALID_ARGUMENT,
        () -> externalLocationUtils.validateExternalStorageAvailable(session, url));
    session.getTransaction().commit();
    assertManagedStorageOverlap(
        url,
        ErrorCode.PERMISSION_DENIED,
        () -> externalLocationUtils.getClientCredentialForPath(url));
    assertThat(
            externalLocationUtils.getClientCredentialForPath(
                NormalizedURL.from(bucket + "/data/ab")))
        .isEmpty();
  }

  /**
   * A path under an external volume can have a managed storage segment as written. Whether it is
   * allowed depends on where the volume is stored.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {"s3://bucket", "gs://bucket", "abfss://container@account.dfs.core.windows.net"})
  public void externalOwnerCannotReachManagedStorageThroughAManagedSegment(String bucket) {
    String managed = "/__unitystorage/catalogs/" + UUID.randomUUID();
    String managedVolume = bucket + "/%62" + managed + "/volumes/" + UUID.randomUUID();
    session.beginTransaction();
    for (String location : List.of(bucket + "/a" + managed, bucket + "/%62" + managed)) {
      session.persist(
          CatalogInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("catalog_" + UUID.randomUUID())
              .storageLocation(location)
              .createdAt(new Date())
              .build());
    }
    for (String location : List.of(bucket + "/%61", managedVolume)) {
      session.persist(
          VolumeInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("volume_" + UUID.randomUUID())
              .storageLocation(location)
              .build());
    }
    session.getTransaction().commit();

    NormalizedURL external = NormalizedURL.from(bucket + "/%61" + managed);
    assertThatThrownBy(() -> externalLocationUtils.getPathAccessCredential(external))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessageContaining("is not accessible through an external location.");
    // The managed volume's own files stay reachable.
    assertThat(
            externalLocationUtils.getPathAccessCredential(
                NormalizedURL.from(managedVolume + "/file")))
        .isEmpty();
  }

  /** An external table or volume stored before its location was checked gets no path credential. */
  @ParameterizedTest
  @ValueSource(
      strings = {"s3://bucket", "gs://bucket", "abfss://container@account.dfs.core.windows.net"})
  public void pathCredentialIsRefusedForAStoredVolumeThatReachesManagedStorage(String bucket) {
    session.beginTransaction();
    session.persist(
        CatalogInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("catalog")
            .storageLocation(bucket + "/a/__unitystorage/catalogs/" + UUID.randomUUID())
            .createdAt(new Date())
            .build());
    for (String location : List.of("/%61", "/%62")) {
      session.persist(
          VolumeInfoDAO.builder()
              .id(UUID.randomUUID())
              .name("volume_" + UUID.randomUUID())
              .storageLocation(bucket + location)
              .build());
    }
    session.getTransaction().commit();

    assertThatThrownBy(
            () ->
                externalLocationUtils.getPathAccessCredential(NormalizedURL.from(bucket + "/%61")))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessageContaining("is not accessible through an external location.");
    assertThat(externalLocationUtils.getPathAccessCredential(NormalizedURL.from(bucket + "/%62")))
        .isEmpty();
  }

  private static void assertManagedStorageOverlap(
      NormalizedURL url, ErrorCode errorCode, ThrowingCallable call) {
    assertThatThrownBy(call)
        .as(url.toString())
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(errorCode))
        .hasMessage("Input path '" + url + "' overlaps with managed storage.");
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket", "gs://bucket"})
  public void registrationRejectsPlainPathAboveLiteralKeysOfStoredAlias(String bucket) {
    // The table's keys are under warehouse/a/, while its decoded path collapses to warehouse/b.
    String root = bucket + "/warehouse";
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("warehouse")
            .url(root)
            .credentialId(createCredential())
            .build());
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .url(root + "/%61/%2E%2E/b")
            .build());
    var parents =
        new RepositoryUtils.CatalogAndSchemaDao(
            CatalogInfoDAO.builder().id(UUID.randomUUID()).build(),
            SchemaInfoDAO.builder().id(UUID.randomUUID()).build());
    assertThatThrownBy(
            () ->
                ExternalLocationUtils.resolveRegistrationStorage(
                    session,
                    parents,
                    NormalizedURL.from(root + "/a"),
                    Optional.empty(),
                    Optional.empty()))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining("storage alias");
    assertThat(
            ExternalLocationUtils.resolveRegistrationStorage(
                    session,
                    parents,
                    NormalizedURL.from(root + "/ab"),
                    Optional.empty(),
                    Optional.empty())
                .location())
        .isEqualTo(NormalizedURL.from(root));
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket", "gs://bucket"})
  public void registrationComparesLiteralKeysUnderStoredDotSegments(String bucket) {
    // The table's keys stay under warehouse/a/%2E%2E/b/ as written. The first request's literal key
    // is under them, while the decoded paths (warehouse/b and c) are disjoint.
    session.beginTransaction();
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("MANAGED")
            .dataSourceFormat("ICEBERG")
            .registrationStorageRoot(bucket + "/warehouse")
            .url(bucket + "/warehouse/a/%2E%2E/b")
            .build());
    assertInvalidRegistrationOverlap(
        NormalizedURL.from(bucket + "/warehouse/%61/%2E%2E/b/%2E%2E/%2E%2E/c"));
    ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
        session, NormalizedURL.from(bucket + "/c"));
  }

  @ParameterizedTest
  @CsvSource({
    "s3://bucket/x/a,s3://bucket/x/%61/%2E%2E/%2E%2E/y,true",
    "s3://bucket/x/a/%2E%2E/b,s3://bucket/x/%61,false",
    "gs://bucket/x/a,gs://bucket/x/%61/%2E%2E/%2E%2E/y,true",
    "gs://bucket/x/a/%2E%2E/b,gs://bucket/x/%61,false"
  })
  public void testRawStorageRootComparesLiteralKeysOfCleanupTask(
      String taskLocation, String root, boolean denied) {
    // A raw storage root is refused when its literal key is under a pending cleanup's key, but a
    // cleanup whose literal key is under the root does not block it (only the root is allocated).
    session.beginTransaction();
    createCleanupTask(taskLocation);
    session.getTransaction().commit();
    NormalizedURL url = NormalizedURL.from(root);
    if (denied) {
      assertPendingCleanupDenied(() -> externalLocationUtils.getMapResourceIdsForPath(url, true));
    } else {
      assertThat(externalLocationUtils.getMapResourceIdsForPath(url, true)).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"TABLE", "VOLUME", "MODEL_VERSION"})
  public void pendingCleanupAllowsDisjointRawStorageRoot(String resourceType) {
    NormalizedURL root = NormalizedURL.from("s3://bucket/warehouse");
    session.beginTransaction();
    new StorageCleanupTaskRepository(sessionFactory)
        .create(
            session,
            ManagedResourceType.valueOf(resourceType),
            UUID.randomUUID(),
            "pending",
            root + "/retired");
    session.getTransaction().commit();
    assertThat(externalLocationUtils.getMapResourceIdsForPath(root, true)).isEmpty();
    session.beginTransaction();
    ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
        session, NormalizedURL.from(root + "/__unitystorage/catalogs/" + UUID.randomUUID()));
    session.getTransaction().commit();
    assertPendingCleanupDenied(() -> externalLocationUtils.validatePathAccess(root));
  }

  /** A storage root is checked without subdirectories, so only its identity's parents match. */
  @ParameterizedTest
  @ValueSource(strings = {"s3", "gs"})
  public void escapedRawStorageRootIsDeniedAboveParentPendingCleanup(String scheme) {
    session.beginTransaction();
    createCleanupTask(scheme + "://bucket/root");
    session.getTransaction().commit();
    assertPendingCleanupDenied(
        () ->
            externalLocationUtils.getMapResourceIdsForPath(
                NormalizedURL.from(scheme + "://bucket/ro%6Ft/new"), true));
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void storedAzurePercentPathsResolveForPathAccess(String scheme) {
    String url = scheme + "://container@account.dfs.core.windows.net/legacy%20root";
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("legacy")
            .url(url)
            .credentialId(createCredential())
            .build());
    session.getTransaction().commit();
    assertThat(externalLocationUtils.getMapResourceIdsForPath(NormalizedURL.from(url + "/table")))
        .containsOnlyKeys(SecurableType.EXTERNAL_LOCATION);
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void findCoveringCredentialRejectsAzurePathAlias(String storedScheme) {
    String otherScheme = storedScheme.equals("abfs") ? "abfss" : "abfs";
    String host = "://container@account.dfs.core.windows.net";
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("azure_loc")
            .url(storedScheme + host + "/root-data")
            .credentialId(createCredential())
            .build());
    session.getTransaction().commit();

    assertThat(
            externalLocationUtils.findCoveringCredential(
                session, NormalizedURL.from(storedScheme + host + "/root-data/file.parquet")))
        .isInstanceOf(CoveringCredential.Covered.class);
    assertThat(
            externalLocationUtils.findCoveringCredential(
                session, NormalizedURL.from(otherScheme + host + "/root-other/file.parquet")))
        .isInstanceOf(CoveringCredential.NotCovered.class);
    for (String scheme : List.of(storedScheme, otherScheme)) {
      assertThatThrownBy(
              () ->
                  externalLocationUtils.findCoveringCredential(
                      session, NormalizedURL.from(scheme + host + "/root%2Ddata/file.parquet")))
          .isInstanceOfSatisfying(
              BaseException.class,
              ex -> {
                assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED);
                assertThat(ex)
                    .hasMessage("Azure path spelling resolves to a different storage resource.");
              });
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void validatePathAccessRejectsAzureExternalLocationAlias(String scheme) {
    String host = scheme + "://container@account.dfs.core.windows.net";
    session.beginTransaction();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("azure_loc")
            .url(host + "/root%2Ddata")
            .credentialId(createCredential())
            .build());
    session.getTransaction().commit();

    assertThatThrownBy(
            () ->
                externalLocationUtils.validatePathAccess(
                    NormalizedURL.from(host + "/root-data/file.parquet")))
        .isInstanceOfSatisfying(
            BaseException.class,
            ex -> {
              assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED);
              assertThat(ex)
                  .hasMessage("Azure path spelling resolves to a different storage resource.");
            });
  }

  @Test
  public void azureSpellingsOfAPathFindOneLocationOrNone() {
    String root = "abfss://container@account.dfs.core.windows.net";
    Map<String, UUID> credentials = new HashMap<>();
    session.beginTransaction();
    for (String url :
        List.of(
            root + "/data",
            root + "/dat%61/nested",
            "abfss://contain%65r@account.dfs.core.windows.net/escaped",
            "abfss://container%40account.dfs.core.windows.net/encoded-at",
            "abfss://other@account.dfs.core.windows.net/data/nested")) {
      credentials.put(url, createCredential());
      session.persist(
          ExternalLocationDAO.builder()
              .id(UUID.randomUUID())
              .name("location_" + credentials.size())
              .url(url)
              .credentialId(credentials.get(url))
              .build());
    }
    session.getTransaction().commit();

    for (String path : List.of(root + "/data/t", root.replace("abfss:", "abfs:") + "/data/t")) {
      assertThat(
              externalLocationUtils
                  .getExternalLocationCredentialForPath(NormalizedURL.from(path))
                  .orElseThrow()
                  .credential()
                  .getId())
          .isEqualTo(credentials.get(root + "/data"));
    }
    // Each of these is under a location written another way, so it is refused whatever it finds.
    for (String path :
        List.of(
            root + "/data/nested/t",
            root + "/dat%61/nested/t",
            root.replace("account", "ACCOUNT") + "/data/t",
            root + "/escaped/t",
            root + "/encoded-at/t")) {
      assertThatThrownBy(
              () ->
                  externalLocationUtils.getExternalLocationCredentialForPath(
                      NormalizedURL.from(path)),
              "%s",
              path)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    }
  }

  @ParameterizedTest
  @CsvSource({"abfs,abfss,", "abfs,abfss,/nested", "abfs,abfs,/nested", "abfss,abfss,/nested"})
  public void storedAzureOverlapsRequireReconciliationBeforeStartup(
      String firstScheme, String secondScheme, String nested) {
    UUID credentialId = UUID.randomUUID();
    UUID duplicateId = UUID.randomUUID();
    String suffix = "://container@account.dfs.core.windows.net/root";
    session.beginTransaction();
    CredentialDAO credential =
        CredentialDAO.builder()
            .id(credentialId)
            .name("credential")
            .purpose(CredentialPurpose.STORAGE)
            .createdAt(new Date())
            .build();
    credential.setAwsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r"));
    session.persist(credential);
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("azure_plain")
            .url(firstScheme + suffix)
            .credentialId(credentialId)
            .build());
    session.persist(
        ExternalLocationDAO.builder()
            .id(duplicateId)
            .name("azure_tls")
            .url(secondScheme + suffix + (nested == null ? "" : nested))
            .credentialId(credentialId)
            .build());
    session.getTransaction().commit();

    assertThatThrownBy(externalLocationUtils::validateStoredAzureLocations)
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION))
        .hasMessageContaining("azure_plain", "azure_tls", "reconcile");
    session.beginTransaction();
    session.remove(session.get(ExternalLocationDAO.class, duplicateId));
    session.getTransaction().commit();
    externalLocationUtils.validateStoredAzureLocations();
    for (String scheme : List.of("abfs", "abfss")) {
      assertThat(
              externalLocationUtils
                  .getExternalLocationCredentialForPath(
                      NormalizedURL.from(scheme + suffix + "/table"))
                  .orElseThrow()
                  .credential()
                  .getId())
          .isEqualTo(credentialId);
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://c@a.dfs.core.windows.net",
        "abfss://c@a.dfs.core.windows.net"
      })
  public void registrationRejectsAmbiguousCloudUris(String storage) {
    for (String suffix : List.of("/orders?query=1", "/orders#fragment")) {
      NormalizedURL path = NormalizedURL.from(storage + "/root" + suffix);
      for (Runnable operation : List.<Runnable>of(path::validateNewCloudStoragePath)) {
        assertThatThrownBy(operation::run)
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
            .hasMessageContaining("must not contain a query or a fragment");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://c@a.dfs.core.windows.net",
        "abfss://c@a.dfs.core.windows.net"
      })
  public void storedCloudRootsRetainTheirSpellingForResourceLookup(String storage) {
    for (String suffix :
        List.of("?query=1", "#fragment", "/a%2Db", "/a%2db", "/%2520", "/caf%c3%a9", "/café")) {
      UUID id = UUID.randomUUID();
      String url = storage + "/root_" + id + suffix;
      session.beginTransaction();
      UUID credentialId = createCredential();
      session.persist(
          ExternalLocationDAO.builder()
              .id(id)
              .name("location_" + id)
              .url(url)
              .credentialId(credentialId)
              .build());
      session.getTransaction().commit();
      for (boolean isStorageRoot : List.of(false, true)) {
        assertThat(
                externalLocationUtils.getMapResourceIdsForPath(
                    NormalizedURL.from(url), isStorageRoot))
            .containsExactlyEntriesOf(Map.of(SecurableType.EXTERNAL_LOCATION, id));
      }
      if (suffix.startsWith("/")) {
        NormalizedURL path = NormalizedURL.from(url);
        path.validateCloudStoragePath();
        externalLocationUtils.validatePathAccess(path);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
    "abfss,false,false",
    "abfss,false,true",
    "abfss,true,false",
    "abfss,true,true",
    "s3,false,false",
    "s3,false,true",
    "s3,true,false",
    "s3,true,true",
    "gs,false,false",
    "gs,false,true",
    "gs,true,false",
    "gs,true,true"
  })
  public void decodedCloudSpellingCannotSkipRegisteredStorageOrRetiredReservations(
      String scheme, boolean retired, boolean escapedResource) {
    String root =
        scheme.equals("abfss")
            ? "abfss://container@account.dfs.core.windows.net/warehouse"
            : scheme + "://bucket/warehouse";
    String table = root + (escapedResource ? "/orders%2Dcurrent" : "/orders-current");
    UUID id = UUID.randomUUID();
    session.beginTransaction();
    UUID credentialId = createCredential();
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("warehouse")
            .url(root)
            .credentialId(credentialId)
            .build());
    if (retired) {
      new StorageCleanupTaskRepository(sessionFactory)
          .create(session, ManagedResourceType.REGISTERED_TABLE, id, "orders", table);
    } else {
      UUID catalogId = UUID.randomUUID();
      UUID schemaId = UUID.randomUUID();
      session.persist(
          CatalogInfoDAO.builder().id(catalogId).name("cat").createdAt(new Date()).build());
      session.persist(
          SchemaInfoDAO.builder()
              .id(schemaId)
              .catalogId(catalogId)
              .name("sch")
              .createdAt(new Date())
              .build());
      session.persist(
          TableInfoDAO.builder()
              .id(id)
              .schemaId(schemaId)
              .name("orders")
              .type("MANAGED")
              .dataSourceFormat("ICEBERG")
              .registrationStorageRoot(root)
              .url(table)
              .createdAt(new Date())
              .build());
    }
    session.getTransaction().commit();

    NormalizedURL storedSpelling =
        NormalizedURL.from(
            root + (escapedResource ? "/orders-current/data" : "/orders%2Dcurrent/data"));
    storedSpelling.validateCloudStoragePath();
    assertThatThrownBy(() -> externalLocationUtils.validatePathAccess(storedSpelling))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessageContaining(
            retired ? "storage cleanup" : "not accessible through an external location");
    if (!retired) {
      for (String path : List.of(table, table + "/data")) {
        assertThatThrownBy(() -> externalLocationUtils.validatePathAccess(NormalizedURL.from(path)))
            .as(path)
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
            .hasMessageContaining("not accessible through an external location");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket", "gs://bucket"})
  public void percentObjectKeysUseDecodedPolicyIdentityForReservations(String storage) {
    session.beginTransaction();
    String root = storage + "/warehouse/sales%20data/value=%2F%25";
    TableInfoDAO table =
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("orders")
            .type("MANAGED")
            .dataSourceFormat("ICEBERG")
            .registrationStorageRoot(storage + "/warehouse")
            .url(root)
            .build();
    session.persist(table);
    for (String path : List.of(root, root + "/data", root.replace("%2F", "/"))) {
      assertInvalidRegistrationOverlap(NormalizedURL.from(path));
    }
    for (String path : List.of(root.replace("%20", "%2520"), root + "-sibling")) {
      ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
          session, NormalizedURL.from(path));
    }
  }

  @Test
  public void completedReservationAllowsLifecycleAndDisjointNamespaceAllocation() {
    session.beginTransaction();
    ExternalLocationDAO external =
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("warehouse")
            .url("s3://bucket/warehouse")
            .credentialId(createCredential())
            .build();
    session.persist(external);
    StorageCleanupTaskDAO task =
        new StorageCleanupTaskRepository(sessionFactory)
            .create(
                session,
                ManagedResourceType.REGISTERED_TABLE,
                UUID.randomUUID(),
                "orders",
                external.getUrl() + "/orders");
    task.setCompletedAt(new Date());
    session.getTransaction().commit();
    NormalizedURL root = NormalizedURL.from(external.getUrl());
    NormalizedURL retired = NormalizedURL.from(task.getStorageLocation());
    assertThat(externalLocationUtils.getMapResourceIdsForPath(root, true))
        .containsEntry(SecurableType.EXTERNAL_LOCATION, external.getId());
    for (String path : List.of(retired.toString(), retired + "/child")) {
      assertPendingCleanupDenied(
          () -> externalLocationUtils.getMapResourceIdsForPath(NormalizedURL.from(path), true));
    }
    // The same parent must still refuse broad read/write path credentials.
    assertPendingCleanupDenied(() -> externalLocationUtils.getMapResourceIdsForPath(root));
    session.beginTransaction();
    assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, root)).isFalse();
    assertThat(ExternalLocationUtils.findLocationUse(session, root).inUse()).isFalse();
    ExternalLocationUtils.validateExternalLocationNotInUse(session, root);
    ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
        session, NormalizedURL.from(root + "/__unitystorage/catalogs/" + UUID.randomUUID()));
    assertThatThrownBy(
            () -> ExternalLocationUtils.validateNotOverlapWithRegisteredTables(session, retired))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("retired");
  }

  @Test
  public void testPendingCleanupUsesCallerTransaction() {
    session.beginTransaction();
    for (String base :
        List.of(
            NormalizedURL.from(tempDir.toUri().toString()).toString(),
            "s3://bucket",
            "gs://bucket",
            "abfs://container@account.dfs.core.windows.net",
            "abfss://container@account.dfs.core.windows.net")) {
      String location = base + "/reserved/deleted";
      StorageCleanupTaskDAO task = createCleanupTask(location);
      for (String overlappingPath :
          List.of(
              base.startsWith("file:") ? "file:///" : base,
              base + "/reserved",
              location,
              location + "/",
              location + "/data",
              base + "/reserved/unused/../deleted")) {
        assertPendingCleanupDenied(
            () ->
                externalLocationUtils.getMapResourceIdsForPath(
                    session, NormalizedURL.from(overlappingPath)));
      }

      for (String unrelatedPath :
          List.of(location + "-sibling", base + "/other", base + "/RESERVED/deleted")) {
        assertThat(
                externalLocationUtils.getMapResourceIdsForPath(
                    session, NormalizedURL.from(unrelatedPath)))
            .isEmpty();
      }
      session.remove(task);
      assertThat(
              externalLocationUtils.getMapResourceIdsForPath(session, NormalizedURL.from(location)))
          .isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(ManagedResourceType.class)
  public void azureCleanupUsesDecodedPathsForEveryPendingResource(ManagedResourceType type) {
    String root = "abfss://container@account.dfs.core.windows.net";
    session.beginTransaction();
    StorageCleanupTaskDAO task =
        new StorageCleanupTaskRepository(sessionFactory)
            .create(session, type, UUID.randomUUID(), "orders", root + "/ware%2Dhouse/retired");
    session.getTransaction().commit();

    for (String scheme : List.of("abfs", "abfss")) {
      String parent = root.replace("abfss:", scheme + ":") + "/ware-house";
      for (String path : List.of(parent, parent + "/retired", parent + "/retired/data")) {
        NormalizedURL location = NormalizedURL.from(path);
        assertPendingCleanupDenied(() -> externalLocationUtils.validatePathAccess(location));
        session.beginTransaction();
        assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, location)).isTrue();
        session.getTransaction().commit();
        if (!path.equals(parent)) {
          assertPendingCleanupDenied(
              () -> externalLocationUtils.getMapResourceIdsForPath(location, true));
        }
      }
      assertThat(externalLocationUtils.getMapResourceIdsForPath(NormalizedURL.from(parent), true))
          .isEmpty();
      assertThat(
              externalLocationUtils.getMapResourceIdsForPath(
                  NormalizedURL.from(parent + "-sibling")))
          .isEmpty();
    }
    session.beginTransaction();
    if (type == ManagedResourceType.REGISTERED_TABLE) {
      task.setCompletedAt(new Date());
      session.merge(task);
    } else {
      session.remove(task);
    }
    session.getTransaction().commit();
    NormalizedURL location = NormalizedURL.from(root + "/ware-house");
    if (type == ManagedResourceType.REGISTERED_TABLE) {
      assertPendingCleanupDenied(() -> externalLocationUtils.validatePathAccess(location));
    } else {
      externalLocationUtils.validatePathAccess(location);
    }
    session.beginTransaction();
    assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, location)).isFalse();
    session.getTransaction().commit();
  }

  @Test
  public void azureRegisteredTableAliasesBlockLaterAllocations() {
    String root = "abfss://container@account.dfs.core.windows.net";
    session.beginTransaction();
    session.persist(
        TableInfoDAO.builder()
            .id(UUID.randomUUID())
            .name("adopted")
            .type("MANAGED")
            .dataSourceFormat("ICEBERG")
            .registrationStorageRoot(root)
            .url(root + "/ware%2Dhouse/retired")
            .build());
    for (String path : List.of("/ware-house", "/ware-house/retired", "/ware-house/retired/data")) {
      assertInvalidRegistrationOverlap(NormalizedURL.from(root + path));
    }
    ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
        session, NormalizedURL.from(root + "/ware-house-sibling"));
  }

  @Test
  public void testLocalRootSubdirectoryQueryExcludesRootItself() {
    session.beginTransaction();
    String child = NormalizedURL.from(tempDir.toUri().toString()).toString();
    for (String url : List.of("file:///", child)) {
      session.persist(
          ExternalLocationDAO.builder()
              .id(UUID.randomUUID())
              .name("location")
              .url(url)
              .credentialId(createCredential())
              .build());
    }
    assertThat(
            ExternalLocationUtils.<ExternalLocationDAO>getEntityDAOsWithURLOverlap(
                session,
                NormalizedURL.from("file:///"),
                SecurableType.EXTERNAL_LOCATION,
                /* limit= */ 10,
                /* includeParent= */ false,
                /* includeSelf= */ false,
                /* includeSubdir= */ true))
        .extracting(ExternalLocationDAO::getUrl)
        .containsExactly(child);
  }

  @Test
  public void testListLocalExternalLocationUrls() {
    session.beginTransaction();
    String externalLocationUrl = NormalizedURL.from(tempDir.resolve("el").toUri()).toString();
    for (String url : List.of(externalLocationUrl, "s3://bucket/el")) {
      session.persist(
          ExternalLocationDAO.builder()
              .id(UUID.randomUUID())
              .name("external_" + url.length())
              .url(url)
              .credentialId(createCredential())
              .build());
    }
    session.getTransaction().commit();

    assertThat(externalLocationUtils.listLocalExternalLocationUrls())
        .containsExactly(externalLocationUrl);
  }

  @Test
  public void testPendingCleanupCoversEveryResourceType() {
    session.beginTransaction();
    StorageCleanupTaskRepository repository = new StorageCleanupTaskRepository(sessionFactory);
    for (ManagedResourceType resourceType : ManagedResourceType.values()) {
      NormalizedURL location = NormalizedURL.from("s3://bucket/" + resourceType);
      repository.create(
          session, resourceType, UUID.randomUUID(), "deleted_resource", location.toString());
      assertPendingCleanupDenied(
          () -> externalLocationUtils.getMapResourceIdsForPath(session, location));
    }
  }

  @Test
  public void testPendingCleanupChecksFullPathsAndLiteralWildcards() {
    session.beginTransaction();
    String commonPrefix = "s3://bucket/" + "a".repeat(800);
    createCleanupTask(commonPrefix + "/stored");
    for (String path :
        List.of(commonPrefix, commonPrefix + "/stored", commonPrefix + "/stored/child")) {
      assertPendingCleanupDenied(
          () -> externalLocationUtils.getMapResourceIdsForPath(session, NormalizedURL.from(path)));
    }
    assertThat(
            externalLocationUtils.getMapResourceIdsForPath(
                session, NormalizedURL.from(commonPrefix + "/sibling")))
        .isEmpty();

    createCleanupTask("s3://bucket/literalX/child");
    createCleanupTask("s3://bucket/percentXYZ25/child");
    for (String path : List.of("s3://bucket/literal_", "s3://bucket/percent%25")) {
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, NormalizedURL.from(path)))
          .isFalse();
      createCleanupTask(path + "/child");
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, NormalizedURL.from(path)))
          .isTrue();
    }
  }

  /**
   * The location and its credential come from one snapshot: a credential change committed between
   * the two reads is not seen, so the pair is one that existed together.
   */
  @Test
  public void testLocationAndCredentialAreReadFromOneSnapshot() {
    UUID credentialId = UUID.randomUUID();
    session.beginTransaction();
    session.persist(
        CredentialDAO.builder()
            .id(credentialId)
            .name("before")
            .credentialType(CredentialDAO.CredentialType.AWS_IAM_ROLE)
            .credential("{}")
            .purpose(CredentialPurpose.STORAGE)
            .createdAt(new Date())
            .build());
    session.persist(
        ExternalLocationDAO.builder()
            .id(UUID.randomUUID())
            .name("external")
            .url("s3://bucket/external")
            .credentialId(credentialId)
            .build());
    session.getTransaction().commit();

    // The pool has one connection, which the lookup holds, so the change uses its own.
    Properties properties = testDatabase.hibernateProperties();
    try (SessionFactory writerFactory =
        testDatabase.openHibernateConfigurator(properties).getSessionFactory()) {
      Runnable renameCredential =
          () ->
              TransactionManager.executeWithTransaction(
                  writerFactory,
                  writer ->
                      writer
                          .createMutationQuery(
                              "UPDATE CredentialDAO SET name = :name WHERE id = :id")
                          .setParameter("name", "after")
                          .setParameter("id", credentialId)
                          .executeUpdate(),
                  "Failed to rename the credential",
                  /* readOnly= */ false);
      assertThat(
              externalLocationUtils
                  .getExternalLocationCredentialForPath(
                      NormalizedURL.from("s3://bucket/external/t"), renameCredential)
                  .orElseThrow()
                  .credential()
                  .getName())
          .isEqualTo("before");
    }
    // A later lookup sees the change.
    assertThat(
            externalLocationUtils
                .getExternalLocationCredentialForPath(NormalizedURL.from("s3://bucket/external/t"))
                .orElseThrow()
                .credential()
                .getName())
        .isEqualTo("after");
  }

  /**
   * The narrowed S3 and GCS alias scan must find what reading every location in the bucket found.
   * Each path is checked against the scan it replaces: the SQL overlap, or the per-location alias
   * check over every pending location with the same scheme and bucket.
   */
  @Test
  public void bucketAliasScanMatchesFullScan() {
    session.beginTransaction();
    List<String> pending =
        List.of(
            "s3://bucket/root/orders-current",
            "s3://bucket/root/orders%2Dcurrent",
            "s3://bucket/root/orders%252Dcurrent",
            "s3://bucket/root/a/b%2Fc",
            "s3://bucket/root/plain/child",
            "s3://bucket/other",
            "s3://other-bucket/root/orders-current",
            "gs://bucket/root/gcs%2Dtable",
            // The bucket prefix LIKE pattern escapes the underscore.
            "gs://my_bucket/root/t%2Dx");
    pending.forEach(this::createCleanupTask);
    createCleanupTask("s3://bucket/root/done%2Dtable").setCompletedAt(new Date());

    List<String> paths =
        List.of(
            "s3://bucket/root/orders-current",
            "s3://bucket/root/orders%2dcurrent",
            "s3://bucket/root/orders%252Dcurrent",
            "s3://bucket/root/orders%2Dcurrent/data",
            "s3://bucket/root",
            "s3://bucket/root/a/b/c",
            "s3://bucket/root/a/b%2Fc/d",
            "s3://bucket/root/a/b",
            "s3://bucket/root/plain",
            "s3://bucket/root/pl%61in",
            "s3://bucket/ro%6Ft/plain",
            "s3://bucket/root/pl%61in/child/z",
            "s3://bucket/root/plain/child/x%2Dy",
            "s3://bucket/root/unrelated%2Dpath",
            "s3://bucket/root/done-table",
            "s3://other-bucket/root/orders%2Dcurrent",
            "gs://bucket/root/gcs-table",
            "gs://bucket/root/gcs%2Dtable/data",
            "gs://my_bucket/root/t-x");
    for (String path : paths) {
      NormalizedURL url = NormalizedURL.from(path);
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, url))
          .as(path)
          .isEqualTo(fullScanPendingCleanupOverlap(pending, url));
    }
    // Found only through the identity of an escaped path or an escaped stored location.
    for (String path :
        List.of(
            "s3://bucket/root/pl%61in",
            "s3://bucket/ro%6Ft/plain",
            "s3://bucket/root/pl%61in/child/z",
            "s3://bucket/root/a/b/c",
            "gs://my_bucket/root/t-x")) {
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, NormalizedURL.from(path)))
          .as(path)
          .isTrue();
    }
    for (String path :
        List.of("s3://bucket/root/unrelated%2Dpath", "s3://bucket/root/done-table")) {
      assertThat(ExternalLocationUtils.hasPendingCleanupOverlap(session, NormalizedURL.from(path)))
          .as(path)
          .isFalse();
    }
  }

  /**
   * For a plain path, the alias scan skips stored S3 and GCS locations that match no alias pattern,
   * so those must be their own identity. A new fold in storageIdentity fails here until its pattern
   * is added.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "s3://bucket/",
        "s3://bucket/root/orders-current",
        "s3://bucket/root/a_b/c.d/e~f/g+h/i=j/k,l/m:n/o@p/q$r/s&t",
        "s3://my.bucket-1/Mixed/Case/Path",
        "gs://bucket/root/gcs-table",
        "gs://bucket/root/a_b/c+d"
      })
  public void locationWithoutAliasSpellingIsItsOwnStorageIdentity(String location) {
    NormalizedURL url = NormalizedURL.from(location);
    assertThat(hasAliasSpelling(url)).isFalse();
    assertThat(ExternalLocationUtils.storageIdentity(url)).isEqualTo(url);
  }

  /** A location with an escape, a query or a fragment can have another identity, so it is read. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket/root/orders%2Dcurrent",
        "s3://bucket/root/orders?x=1",
        "s3://bucket/root/orders#x",
        "gs://bucket/root/gcs%2Dtable"
      })
  public void locationWithAliasSpellingCanDifferFromItsStorageIdentity(String location) {
    NormalizedURL url = NormalizedURL.from(location);
    assertThat(hasAliasSpelling(url)).isTrue();
    assertThat(ExternalLocationUtils.storageIdentity(url)).isNotEqualTo(url);
  }

  /** Matches the SQL LIKE patterns of the alias scan, which use {@code !} as the escape. */
  private static boolean hasAliasSpelling(NormalizedURL url) {
    return ExternalLocationUtils.ALIAS_SPELLING_PATTERNS.stream()
        .map(like -> like.replace("!%", "\0").replace("%", "\\E.*\\Q").replace("\0", "%"))
        .anyMatch(like -> url.toString().matches("\\Q" + like + "\\E"));
  }

  private static boolean fullScanPendingCleanupOverlap(List<String> pending, NormalizedURL path) {
    String bucket = path.toUri().getScheme() + "://" + path.toUri().getRawAuthority();
    return pending.stream()
        .anyMatch(
            stored -> {
              NormalizedURL storedUrl = NormalizedURL.from(stored);
              return ExternalLocationUtils.stillCovers(storedUrl, path)
                  || ExternalLocationUtils.stillCovers(path, storedUrl)
                  || (stored.startsWith(bucket)
                      && ExternalLocationUtils.hasStorageAlias(path, stored, true));
            });
  }

  private StorageCleanupTaskDAO createCleanupTask(String location) {
    return new StorageCleanupTaskRepository(sessionFactory)
        .create(session, ManagedResourceType.TABLE, UUID.randomUUID(), "orders", location);
  }

  private static void assertPendingCleanupDenied(Runnable action) {
    assertThatThrownBy(action::run)
        .isInstanceOfSatisfying(
            BaseException.class,
            exception -> {
              assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED);
              assertThat(exception)
                  .hasMessage(
                      "Input path overlaps pending storage cleanup or a retired registered"
                          + " directory.");
            });
  }

  @Test
  public void testGetParentAndCurrentPathsList() {
    // Test S3 nested path
    validateGetParentPathsList(
        List.of(
            "s3://bucket/path/to/file",
            "s3://bucket/path/to/file/",
            "s3://bucket/path/to/file///",
            "s3://bucket/path////to/file/",
            "s3://bucket///path/to/file//"),
        List.of("s3://bucket/path/to", "s3://bucket/path", "s3://bucket"));

    // Test S3 single path level
    validateGetParentPathsList(
        List.of(
            "s3://bucket/path", "s3://bucket/path/", "s3://bucket/path//", "s3://bucket/path///"),
        List.of("s3://bucket"));

    // Test S3 bucket only (no path)
    validateGetParentPathsList(
        List.of("s3://bucket", "s3://bucket/", "s3://bucket//", "s3://bucket///"), List.of());

    // Test Azure Blob Storage nested path
    validateGetParentPathsList(
        List.of(
            "abfs://container@storage.dfs.core.windows.net/path/to/file",
            "abfs://container@storage.dfs.core.windows.net/path/to/file/",
            "abfs://container@storage.dfs.core.windows.net/path/to/file///",
            "abfs://container@storage.dfs.core.windows.net/path////to/file/",
            "abfs://container@storage.dfs.core.windows.net///path/to/file//"),
        List.of(
            "abfs://container@storage.dfs.core.windows.net/path/to",
            "abfs://container@storage.dfs.core.windows.net/path",
            "abfs://container@storage.dfs.core.windows.net"));

    // Test Azure Blob Storage single path level
    validateGetParentPathsList(
        List.of(
            "abfs://container@storage.dfs.core.windows.net/path",
            "abfs://container@storage.dfs.core.windows.net/path/",
            "abfs://container@storage.dfs.core.windows.net/path//",
            "abfs://container@storage.dfs.core.windows.net/path///"),
        List.of("abfs://container@storage.dfs.core.windows.net"));

    // Test Azure Blob Storage container only (no path)
    validateGetParentPathsList(
        List.of(
            "abfs://container@storage.dfs.core.windows.net",
            "abfs://container@storage.dfs.core.windows.net/",
            "abfs://container@storage.dfs.core.windows.net//",
            "abfs://container@storage.dfs.core.windows.net///"),
        List.of());

    // Test Google Cloud Storage nested path
    validateGetParentPathsList(
        List.of(
            "gs://bucket/path/to/file",
            "gs://bucket/path/to/file/",
            "gs://bucket/path/to/file///",
            "gs://bucket/path////to/file/",
            "gs://bucket///path/to/file//"),
        List.of("gs://bucket/path/to", "gs://bucket/path", "gs://bucket"));

    // Test Google Cloud Storage single path level
    validateGetParentPathsList(
        List.of(
            "gs://bucket/path", "gs://bucket/path/", "gs://bucket/path//", "gs://bucket/path///"),
        List.of("gs://bucket"));

    // Test Google Cloud Storage bucket only (no path)
    validateGetParentPathsList(
        List.of("gs://bucket", "gs://bucket/", "gs://bucket//", "gs://bucket///"), List.of());

    // Test file:// nested path
    validateGetParentPathsList(
        List.of(
            "file:///path/to/file",
            "file:///path/to/file/",
            "file:///path/to/file///",
            "file:///path////to/file/",
            "file://///path/to/file//"),
        List.of("file:///path/to", "file:///path", "file:///"));

    // Test file:// single path level
    validateGetParentPathsList(
        List.of(
            "file:///path",
            "file:///path/",
            "file:///path//",
            "file:////path///",
            "file:///path///",
            "file://path///",
            "file:/path///",
            "file:///path///"),
        List.of("file:///"));

    // Test file:// root only
    validateGetParentPathsList(List.of("file:/", "file:///", "file:////", "file://///"), List.of());

    // Test local FS nested path
    validateGetParentPathsList(
        List.of(
            "/path/to/file",
            "/path/to/file/",
            "/path/to/file///",
            "/path////to/file/",
            "///path/to/file//"),
        List.of("file:///path/to", "file:///path", "file:///"));

    // Test local FS single path level
    validateGetParentPathsList(
        List.of("/path", "/path/", "/path//", "//path//", "///path///", "/path///"),
        List.of("file:///"));

    // Test local FS root only
    validateGetParentPathsList(List.of("/", "///", "/////"), List.of());

    // Test deeply nested path (10 levels)
    validateGetParentPathsList(
        List.of("s3://bucket/a/b/c/d/e/f/g/h/i/j"),
        List.of(
            "s3://bucket/a/b/c/d/e/f/g/h/i",
            "s3://bucket/a/b/c/d/e/f/g/h",
            "s3://bucket/a/b/c/d/e/f/g",
            "s3://bucket/a/b/c/d/e/f",
            "s3://bucket/a/b/c/d/e",
            "s3://bucket/a/b/c/d",
            "s3://bucket/a/b/c",
            "s3://bucket/a/b",
            "s3://bucket/a",
            "s3://bucket"));
  }

  @Test
  public void testEscapeLikePattern() {
    // Test string with no special characters
    String noSpecialResult = ExternalLocationUtils.escapeLikePattern("s3://bucket/path");
    assertThat(noSpecialResult).isEqualTo("s3://bucket/path");

    // Test string with percent sign
    String percentResult = ExternalLocationUtils.escapeLikePattern("s3://bucket/path%test");
    assertThat(percentResult).isEqualTo("s3://bucket/path\\%test");

    // Test string with underscore
    String underscoreResult = ExternalLocationUtils.escapeLikePattern("s3://bucket/path_test");
    assertThat(underscoreResult).isEqualTo("s3://bucket/path\\_test");

    // Test string with backslash
    String backslashResult = ExternalLocationUtils.escapeLikePattern("s3://bucket/path\\test");
    assertThat(backslashResult).isEqualTo("s3://bucket/path\\\\test");

    // Test string with all special characters
    String allSpecialResult = ExternalLocationUtils.escapeLikePattern("s3://bucket/a%b_c\\d");
    assertThat(allSpecialResult).isEqualTo("s3://bucket/a\\%b\\_c\\\\d");

    // Test empty string
    String emptyResult = ExternalLocationUtils.escapeLikePattern("");
    assertThat(emptyResult).isEqualTo("");
  }

  @Test
  public void testUnsupportedSecurableType() {
    // METASTORE, CREDENTIAL, FUNCTION are not supported for URL overlap checks
    assertThatThrownBy(
            () ->
                ExternalLocationUtils.getEntityDAOsWithURLOverlap(
                    null,
                    NormalizedURL.from("s3://bucket/path"),
                    SecurableType.METASTORE,
                    /* limit= */ 1,
                    /* includeParent= */ true,
                    /* includeSelf= */ true,
                    /* includeSubdir= */ true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unsupported securable type for URL overlap check");

    assertThatThrownBy(
            () ->
                ExternalLocationUtils.getEntityDAOsWithURLOverlap(
                    null,
                    NormalizedURL.from("s3://bucket/path"),
                    SecurableType.CREDENTIAL,
                    /* limit= */ 1,
                    /* includeParent= */ true,
                    /* includeSelf= */ true,
                    /* includeSubdir= */ true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unsupported securable type for URL overlap check");

    assertThatThrownBy(
            () ->
                ExternalLocationUtils.getEntityDAOsWithURLOverlap(
                    null,
                    NormalizedURL.from("s3://bucket/path"),
                    SecurableType.FUNCTION,
                    /* limit= */ 1,
                    /* includeParent= */ true,
                    /* includeSelf= */ true,
                    /* includeSubdir= */ true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unsupported securable type for URL overlap check");
  }

  /**
   * Validates a query generated by {@link
   * ExternalLocationUtils#generateEntitiesDAOsWithURLOverlapQuery} that it has exactly the same
   * query string and parameters.
   *
   * @param query The query to be validated.
   * @param expectedQueryString The query must have this query string.
   * @param expectedMatchPaths They query must have this as :matchPaths parameter. Or it must have
   *     no :matchPaths parameter if expectedMatchPaths is null.
   * @param expectedLikePattern They query must have this as :likePattern parameter. Or it must have
   *     no :likePattern parameter if expectedLikePattern is null.
   */
  private void validateQuery(
      Query<ExternalLocationDAO> query,
      String expectedQueryString,
      List<String> expectedMatchPaths,
      String expectedLikePattern) {
    String queryString = query.getQueryString();
    assertThat(queryString).isEqualTo(expectedQueryString);
    if (expectedMatchPaths != null) {
      List<String> matchPaths1 = (List<String>) query.getParameterValue("matchPaths");
      assertThat(matchPaths1).isEqualTo(expectedMatchPaths);
    } else {
      assertThatThrownBy(() -> query.getParameterValue("matchPaths"))
          .isInstanceOf(IllegalArgumentException.class);
    }
    if (expectedLikePattern != null) {
      String likePattern = (String) query.getParameterValue("likePattern");
      assertThat(likePattern).isEqualTo(expectedLikePattern);
    } else {
      assertThatThrownBy(() -> query.getParameterValue("likePattern"))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  public void testGenerateEntitiesDAOsWithURLOverlapQueryWithRealSession() {
    // Test 1: includeSelf only
    Query<ExternalLocationDAO> query1 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ false,
            /* includeSelf= */ true,
            /* includeSubdir= */ false);

    validateQuery(
        query1,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket/path"),
        null);

    // Test 2: includeParent only
    Query<ExternalLocationDAO> query2 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path/to/file"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ true,
            /* includeSelf= */ false,
            /* includeSubdir= */ false);

    validateQuery(
        query2,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket/path/to", "s3://bucket/path", "s3://bucket"),
        null);

    // Test 3: includeSubdir only
    Query<ExternalLocationDAO> query3 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ false,
            /* includeSelf= */ false,
            /* includeSubdir= */ true);

    validateQuery(
        query3,
        "FROM ExternalLocationDAO WHERE url LIKE :likePattern ESCAPE '\\' "
            + "ORDER BY LENGTH(url) DESC",
        null,
        "s3://bucket/path/%");

    // Test 4: includeParent + includeSelf
    Query<ExternalLocationDAO> query4 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ false);

    validateQuery(
        query4,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket", "s3://bucket/path"),
        null);

    // Test 5: includeSelf + includeSubdir
    Query<ExternalLocationDAO> query5 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ false,
            /* includeSelf= */ true,
            /* includeSubdir= */ true);

    validateQuery(
        query5,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) OR url LIKE :likePattern "
            + "ESCAPE '\\' ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket/path"),
        "s3://bucket/path/%");

    // Test 6: includeParent + includeSubdir
    Query<ExternalLocationDAO> query6 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path/to/file"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ true,
            /* includeSelf= */ false,
            /* includeSubdir= */ true);

    validateQuery(
        query6,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) OR url LIKE :likePattern "
            + "ESCAPE '\\' ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket/path/to", "s3://bucket/path", "s3://bucket"),
        "s3://bucket/path/to/file/%");

    // Test 7: All three flags (includeParent + includeSelf + includeSubdir)
    Query<ExternalLocationDAO> query7 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path/to/file"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ true);

    validateQuery(
        query7,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) OR url LIKE :likePattern "
            + "ESCAPE '\\' ORDER BY LENGTH(url) DESC",
        List.of(
            "s3://bucket/path/to", "s3://bucket/path", "s3://bucket", "s3://bucket/path/to/file"),
        "s3://bucket/path/to/file/%");

    // Test 8: Special characters in URL - verify proper escaping
    // Using URL-encoded characters: %25 for %, %5C for \, _ stays as-is. Un-encoded characters
    // will be rejected by NormalizedURL.
    Query<ExternalLocationDAO> query8 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path%25test_file%5Cdata/"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ true);

    validateQuery(
        query8,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) OR url LIKE :likePattern ESCAPE '\\' "
            + "ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket", "s3://bucket/path%25test_file%5Cdata"),
        "s3://bucket/path\\%25test\\_file\\%5Cdata/%");

    // Test 9: URL with trailing slash - should be normalized
    // The normalized URL will have trailing slashes removed
    Query<ExternalLocationDAO> query9 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("s3://bucket/path/"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ false,
            /* includeSelf= */ true,
            /* includeSubdir= */ true);

    validateQuery(
        query9,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) OR url LIKE :likePattern "
            + "ESCAPE '\\' ORDER BY LENGTH(url) DESC",
        List.of("s3://bucket/path"),
        "s3://bucket/path/%");

    // Test 10: URL from local path
    // The normalized URL will have file:/// prefix.
    Query<ExternalLocationDAO> query10 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("/tmp/path/"),
            SecurableType.EXTERNAL_LOCATION,
            /* limit= */ 10,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ true);

    validateQuery(
        query10,
        "FROM ExternalLocationDAO WHERE url IN (:matchPaths) OR url LIKE :likePattern "
            + "ESCAPE '\\' ORDER BY LENGTH(url) DESC",
        List.of("file:///tmp", "file:///", "file:///tmp/path"),
        "file:///tmp/path/%");

    // Test 11: look for uncommitted staging tables
    Query<ExternalLocationDAO> query11 =
        ExternalLocationUtils.generateEntitiesDAOsWithURLOverlapQuery(
            session,
            NormalizedURL.from("/tmp/path"),
            ExternalLocationUtils.UNCOMMITTED_STAGING_TABLE_DAO_INFO,
            /* limit= */ 10,
            /* includeParent= */ false,
            /* includeSelf= */ false,
            /* includeSubdir= */ true);

    validateQuery(
        query11,
        "FROM StagingTableDAO WHERE stageCommitted=false AND "
            + "(stagingLocation LIKE :likePattern ESCAPE '\\') "
            + "ORDER BY LENGTH(stagingLocation) DESC",
        null,
        "file:///tmp/path/%");
  }

  @Test
  public void testManagedLocation() {
    NormalizedURL parentStorageLocation = NormalizedURL.from("file:///tmp/storage");

    // Test table path generation
    UUID tableId = UUID.randomUUID();
    NormalizedURL tablePathUri =
        ExternalLocationUtils.getManagedLocationForTable(parentStorageLocation, tableId);
    assertThat(tablePathUri.toString()).isEqualTo("file:///tmp/storage/tables/" + tableId);

    // Test volume path generation
    UUID volumeId = UUID.randomUUID();
    NormalizedURL volumePathUri =
        ExternalLocationUtils.getManagedLocationForVolume(parentStorageLocation, volumeId);
    assertThat(volumePathUri.toString()).isEqualTo("file:///tmp/storage/volumes/" + volumeId);

    // Test catalog path generation
    UUID catalogId = UUID.randomUUID();
    NormalizedURL catalogPathUri =
        ExternalLocationUtils.getManagedLocationForCatalog(parentStorageLocation, catalogId);
    assertThat(catalogPathUri.toString())
        .isEqualTo("file:///tmp/storage/__unitystorage/catalogs/" + catalogId);

    // Test schema path generation
    UUID schemaId = UUID.randomUUID();
    NormalizedURL schemaPathUri =
        ExternalLocationUtils.getManagedLocationForSchema(parentStorageLocation, schemaId);
    assertThat(schemaPathUri.toString())
        .isEqualTo("file:///tmp/storage/__unitystorage/schemas/" + schemaId);
  }
}
