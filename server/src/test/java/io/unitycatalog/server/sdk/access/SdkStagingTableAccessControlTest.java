package io.unitycatalog.server.sdk.access;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.PermissionsChange;
import io.unitycatalog.client.model.Privilege;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdatePermissions;
import io.unitycatalog.control.model.Email;
import io.unitycatalog.control.model.UserResource;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Access control tests for staging tables that require authorization to be enabled.
 *
 * <p>Abstract base class. {@link SdkUCStagingTableAccessControlTest} runs the suite using UC REST
 * createStagingTable / createTable; {@link SdkDeltaStagingTableAccessControlTest} runs the same
 * suite against the Delta REST endpoints. The two surfaces share the persist-layer cross-principal
 * check at {@code StagingTableRepository.commitStagingTable}, so both subclasses must observe
 * identical staging-table access-control behavior; running the same {@code @Test} against both
 * ensures they don't drift.
 *
 * <p>All surface-specific RPCs are encapsulated behind {@link #createStaging}, {@link
 * #finalizeManagedTable}, and {@link #fetchTempCreds}; the abstract test body imports neither
 * surface's TablesApi nor TemporaryCredentialsApi. SchemasApi is used inline because it's
 * surface-independent.
 */
public abstract class SdkStagingTableAccessControlTest extends SdkAccessControlBaseCRUDTest {

  /** Just-created staging table identifier (id + storage location). */
  protected record StagingHandle(String id, String location) {}

  /** Result of finalizing a managed table from a staging location. */
  protected record FinalizedTable(String tableId, String storageLocation) {}

  /** Surface-specific {@code createStagingTable} RPC. */
  protected abstract StagingHandle createStaging(
      ServerConfig config, String catalog, String schema, String name) throws Exception;

  /** Surface-specific {@code createTable} RPC that finalizes a managed table from a staging. */
  protected abstract FinalizedTable finalizeManagedTable(
      ServerConfig config, StagingHandle staging, String name) throws Exception;

  /**
   * Surface-specific temporary-credentials RPC for the table identified by {@code tableId} (which
   * may be a staging-table UUID or a regular-table UUID). The UC REST and Delta REST surfaces
   * expose different RPCs ({@code generateTemporaryTableCredentials} vs {@code
   * getStagingTableCredentials}) but both gate through the same {@code @AuthorizeResourceKey}-
   * resolved ownership check, so the access-control semantics this test pins must hold on either
   * surface; each subclass implements this against its own RPC.
   */
  protected abstract void fetchTempCreds(ServerConfig config, String tableId) throws Exception;

  /**
   * Asserts {@code executable} is denied in this surface's error dialect. UC and Delta endpoints
   * render the same denial differently, so each subclass asserts its own envelope rather than the
   * test body accepting either.
   */
  protected abstract void assertDeniedInSurfaceFormat(Executable executable);

  /**
   * As {@link #assertDeniedInSurfaceFormat(Executable)}, and additionally asserts the denial
   * reason. Use when the test cares which authorization check rejected the request.
   */
  protected abstract void assertDeniedInSurfaceFormat(
      Executable executable, String containsMessage);

  /** Asserts {@code executable} fails with INVALID_ARGUMENT in this surface's error dialect. */
  protected abstract void assertInvalidArgumentInSurfaceFormat(
      Executable executable, String containsMessage);

  /**
   * Test that attempting to create a managed table from another user's staging table fails with
   * PERMISSION_DENIED error.
   *
   * <p>This test validates that the ownership check in staging table commit properly prevents users
   * from creating tables from staging locations they don't own.
   */
  @Test
  public void testManagedTableCreationByDifferentUserShouldFail() throws Exception {
    // Create test users in the database first
    String userAEmail = "user_a@example.com";
    String userBEmail = "user_b@example.com";
    createTestUser(userAEmail, "User A");
    createTestUser(userBEmail, "User B");

    // Grant permissions to both users on metastore, catalog, and schema
    for (String email : List.of(userAEmail, userBEmail)) {
      grantPermissions(email, SecurableType.METASTORE, METASTORE_NAME, Privileges.CREATE_CATALOG);
      grantPermissions(
          email, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
      grantPermissions(
          email,
          SecurableType.SCHEMA,
          TestUtils.SCHEMA_FULL_NAME,
          Privileges.USE_SCHEMA,
          Privileges.CREATE_TABLE);
    }

    ServerConfig userAConfig = createTestUserServerConfig(userAEmail);
    ServerConfig userBConfig = createTestUserServerConfig(userBEmail);

    // Step 1: User A creates a staging table (surface-specific).
    StagingHandle staging =
        createStaging(
            userAConfig, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertThat(staging.location()).isNotNull();

    // Step 2: temp-creds access control on the staging table -- exercised against the subclass's
    // own surface (UC REST generateTemporaryTableCredentials / Delta REST
    // getStagingTableCredentials).
    // Owner allowed; non-owner denied.
    fetchTempCreds(userAConfig, staging.id());
    assertDeniedInSurfaceFormat(() -> fetchTempCreds(userBConfig, staging.id()));
    // The owner also needs USE_SCHEMA and USE_CATALOG, as for a table's credentials.
    grantsApi.update(
        SecurableType.SCHEMA,
        TestUtils.SCHEMA_FULL_NAME,
        new UpdatePermissions()
            .changes(
                List.of(
                    new PermissionsChange()
                        .principal(userAEmail)
                        .add(List.of())
                        .remove(List.of(Privilege.USE_SCHEMA)))));
    assertDeniedInSurfaceFormat(() -> fetchTempCreds(userAConfig, staging.id()));
    grantPermissions(
        userAEmail, SecurableType.SCHEMA, TestUtils.SCHEMA_FULL_NAME, Privileges.USE_SCHEMA);
    fetchTempCreds(userAConfig, staging.id());
    grantsApi.update(
        SecurableType.CATALOG,
        TestUtils.CATALOG_NAME,
        new UpdatePermissions()
            .changes(
                List.of(
                    new PermissionsChange()
                        .principal(userAEmail)
                        .add(List.of())
                        .remove(List.of(Privilege.USE_CATALOG)))));
    assertDeniedInSurfaceFormat(() -> fetchTempCreds(userAConfig, staging.id()));
    grantPermissions(
        userAEmail, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    fetchTempCreds(userAConfig, staging.id());

    // createStagingTable authz (catalog USE_CATALOG/OWNER + schema USE_SCHEMA+CREATE_TABLE OR
    // schema OWNER). Both surfaces share the same SpEL constant
    // AuthorizeExpressions.CREATE_STAGING_TABLE; this section exercises both arms of the OR
    // through the abstract createStaging so each subclass tests its own RPC.

    // User A covers the `USE_SCHEMA + CREATE_TABLE` arm -- granted at the top of the test, but
    // not schema OWNER.
    assertThat(
            createStaging(
                userAConfig,
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                "staging_allowed_via_use_schema"))
        .isNotNull();

    // User D covers the `schema OWNER` arm. OWNER is not grantable via the API (it's implicit from
    // creating a resource), so User D creates their own schema and then creates a staging table in
    // it -- with no explicit CREATE_TABLE grant, only the schema OWNER path can admit this call.
    String userDEmail = "user_d@example.com";
    String userDSchema = "user_d_schema";
    createTestUser(userDEmail, "User D");
    grantPermissions(
        userDEmail,
        SecurableType.CATALOG,
        TestUtils.CATALOG_NAME,
        Privileges.USE_CATALOG,
        Privileges.CREATE_SCHEMA);
    ServerConfig userDConfig = createTestUserServerConfig(userDEmail);
    new SchemasApi(TestUtils.createApiClient(userDConfig))
        .createSchema(new CreateSchema().name(userDSchema).catalogName(TestUtils.CATALOG_NAME));
    assertThat(
            createStaging(
                userDConfig,
                TestUtils.CATALOG_NAME,
                userDSchema,
                "staging_allowed_via_schema_owner"))
        .isNotNull();

    // User C has USE_CATALOG only (neither arm of the OR satisfied) -- denied.
    String userCEmail = "user_c@example.com";
    createTestUser(userCEmail, "User C");
    grantPermissions(
        userCEmail, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    ServerConfig userCConfig = createTestUserServerConfig(userCEmail);
    assertDeniedInSurfaceFormat(
        () ->
            createStaging(
                userCConfig, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "staging_denied"));

    // Steps 3+4: User B's createTable on User A's staging is rejected at commitStagingTable;
    // User A's same request succeeds and produces a regular table that reuses the staging UUID
    // and storage location.
    assertDeniedInSurfaceFormat(
        () -> finalizeManagedTable(userBConfig, staging, TestUtils.TABLE_NAME),
        "User attempts to create table on a staging location without ownership");
    FinalizedTable finalized = finalizeManagedTable(userAConfig, staging, TestUtils.TABLE_NAME);
    assertThat(finalized.storageLocation()).isEqualTo(staging.location());
    assertThat(finalized.tableId()).isEqualTo(staging.id());

    // Step 5: User B calls the temp-creds RPC with User A's regular-table UUID. The
    // surface-specific Delta {@code getStagingTableCredentials} handler has a "reject if not a
    // staging table" branch that returns 404 -- but that 404 is unreachable for a non-owner
    // because authz (@AuthorizeResourceKey resolves the UUID in the graph, finds User B is not
    // OWNER) rejects with 403 before the handler runs. UC REST's
    // {@code generateTemporaryTableCredentials} reaches the same 403 via its own ownership check.
    // Either subclass's surface must exhibit the fail-closed 403; we don't pin which one wins for
    // an owner-with-regular-UUID call here.
    assertDeniedInSurfaceFormat(() -> fetchTempCreds(userBConfig, finalized.tableId()));
  }

  /**
   * A staging table commits only as the table it was staged for. The table takes the staging
   * table's id, which stays under the staging schema in the authorization hierarchy, so a table
   * committed into another schema would also inherit the grants of the schema it was staged in.
   */
  @Test
  public void testManagedTableCreationForAnotherSchemaOrNameShouldFail() throws Exception {
    String email = "user_a@example.com";
    String otherSchema = "other_schema";
    createTestUser(email, "User A");
    grantPermissions(
        email,
        SecurableType.CATALOG,
        TestUtils.CATALOG_NAME,
        Privileges.USE_CATALOG,
        Privileges.CREATE_SCHEMA);
    grantPermissions(
        email,
        SecurableType.SCHEMA,
        TestUtils.SCHEMA_FULL_NAME,
        Privileges.USE_SCHEMA,
        Privileges.CREATE_TABLE);
    ServerConfig config = createTestUserServerConfig(email);
    new SchemasApi(TestUtils.createApiClient(config))
        .createSchema(new CreateSchema().name(otherSchema).catalogName(TestUtils.CATALOG_NAME));
    String message = "was created for a different catalog, schema or table name";

    // finalizeManagedTable creates the table in TestUtils.SCHEMA_NAME.
    StagingHandle stagedInOtherSchema =
        createStaging(config, TestUtils.CATALOG_NAME, otherSchema, TestUtils.TABLE_NAME);
    assertInvalidArgumentInSurfaceFormat(
        () -> finalizeManagedTable(config, stagedInOtherSchema, TestUtils.TABLE_NAME), message);

    StagingHandle staging =
        createStaging(config, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertInvalidArgumentInSurfaceFormat(
        () -> finalizeManagedTable(config, staging, "other_name"), message);
    // The rejected commits left the staging table uncommitted.
    assertThat(finalizeManagedTable(config, staging, TestUtils.TABLE_NAME).tableId())
        .isEqualTo(staging.id());
  }

  /**
   * A user created again with the creator's email does not own the creator's staging table, for
   * each way a staging table records its creator.
   */
  @Test
  public void testRecreatedEmailCannotFinalizeTheDeletedUsersStagingTable() throws Exception {
    for (CreatorRecord record : CreatorRecord.values()) {
      String email = "user_e_" + record.suffix() + "@example.com";
      String table = TestUtils.TABLE_NAME + "_e_" + record.suffix();
      String userId = createUserWithStagingRights(email).getId();
      StagingHandle staging =
          createStaging(
              createTestUserServerConfig(email),
              TestUtils.CATALOG_NAME,
              TestUtils.SCHEMA_NAME,
              table);
      if (record == CreatorRecord.WITH_ID) {
        // A new staging table stores its creator's user id.
        assertThat(
                CreatorRecord.storedCreatorId(
                    hibernateConfigurator.getSessionFactory(), StagingTableDAO.class, staging.id()))
            .isEqualTo(UUID.fromString(userId));
      }
      record.apply(hibernateConfigurator.getSessionFactory(), StagingTableDAO.class, staging.id());
      usersApi.deleteUser(userId);
      createUserWithStagingRights(email);

      assertDeniedInSurfaceFormat(
          () -> finalizeManagedTable(createTestUserServerConfig(email), staging, table),
          "User attempts to create table on a staging location without ownership");
    }
  }

  /**
   * A creator whose email was changed still finalizes their staging table under the new email, for
   * each way a staging table records its creator.
   */
  @Test
  public void testRenamedCreatorCanStillFinalizeTheirStagingTable() throws Exception {
    for (CreatorRecord record : CreatorRecord.values()) {
      String email = "user_g_" + record.suffix() + "@example.com";
      String newEmail = "user_g_renamed_" + record.suffix() + "@example.com";
      String table = TestUtils.TABLE_NAME + "_g_" + record.suffix();
      String userId = createUserWithStagingRights(email).getId();
      StagingHandle staging =
          createStaging(
              createTestUserServerConfig(email),
              TestUtils.CATALOG_NAME,
              TestUtils.SCHEMA_NAME,
              table);
      // Another user's staging table, which the rename must leave to that user.
      String otherEmail = "user_h_" + record.suffix() + "@example.com";
      String otherTable = TestUtils.TABLE_NAME + "_h_" + record.suffix();
      createUserWithStagingRights(otherEmail);
      StagingHandle otherStaging =
          createStaging(
              createTestUserServerConfig(otherEmail),
              TestUtils.CATALOG_NAME,
              TestUtils.SCHEMA_NAME,
              otherTable);
      record.apply(hibernateConfigurator.getSessionFactory(), StagingTableDAO.class, staging.id());
      record.apply(
          hibernateConfigurator.getSessionFactory(), StagingTableDAO.class, otherStaging.id());
      usersApi.updateUser(
          userId,
          new UserResource().id(userId).emails(List.of(new Email().value(newEmail).primary(true))));

      // The new email replaces the old one, and the pinned id doesn't write the old one back. An
      // upper-case email isn't the old email exactly, so it stays; the id makes the row the
      // user's.
      String creator =
          hibernateConfigurator
              .getSessionFactory()
              .fromTransaction(
                  session ->
                      session
                          .createQuery(
                              "SELECT createdBy FROM StagingTableDAO WHERE name = :name",
                              String.class)
                          .setParameter("name", table)
                          .uniqueResult());
      assertThat(creator)
          .isEqualTo(
              record == CreatorRecord.UPPER_CASE_EMAIL_ONLY
                  ? email.toUpperCase(Locale.ROOT)
                  : newEmail);
      assertThat(
              finalizeManagedTable(createTestUserServerConfig(newEmail), staging, table).tableId())
          .isEqualTo(staging.id());
      assertThat(
              finalizeManagedTable(createTestUserServerConfig(otherEmail), otherStaging, otherTable)
                  .tableId())
          .isEqualTo(otherStaging.id());
    }
  }

  /** A staging table from before created_by_id existed has only the creator's email. */
  @Test
  public void testStagingTableWithoutCreatorIdIsFinalizedByTheCreatorEmail() throws Exception {
    String email = "user_f@example.com";
    createUserWithStagingRights(email);
    ServerConfig config = createTestUserServerConfig(email);
    StagingHandle staging =
        createStaging(config, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    hibernateConfigurator
        .getSessionFactory()
        .inTransaction(
            session ->
                session
                    .createNativeMutationQuery("UPDATE uc_staging_tables SET created_by_id = NULL")
                    .executeUpdate());

    assertThat(finalizeManagedTable(config, staging, TestUtils.TABLE_NAME).tableId())
        .isEqualTo(staging.id());
  }

  private UserResource createUserWithStagingRights(String email) throws Exception {
    UserResource user = createTestUser(email, "User " + email);
    grantPermissions(email, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    grantPermissions(
        email,
        SecurableType.SCHEMA,
        TestUtils.SCHEMA_FULL_NAME,
        Privileges.USE_SCHEMA,
        Privileges.CREATE_TABLE);
    return user;
  }
}
