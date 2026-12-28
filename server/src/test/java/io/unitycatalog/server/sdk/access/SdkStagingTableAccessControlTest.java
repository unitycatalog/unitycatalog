package io.unitycatalog.server.sdk.access;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.api.DeltaCommitsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.DeltaCommit;
import io.unitycatalog.client.model.DeltaCommitInfo;
import io.unitycatalog.client.model.PermissionsChange;
import io.unitycatalog.client.model.Privilege;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdatePermissions;
import io.unitycatalog.client.model.UpdateTable;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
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

  /**
   * Result of finalizing a managed table from a staging location. {@code response} is the surface's
   * whole create response, so comparing two results compares everything the caller got.
   */
  protected record FinalizedTable(String tableId, String storageLocation, Object response) {}

  /**
   * The create request {@link #finalizeManagedTable} sends: as staged, or differing in one part.
   */
  protected enum CreateRequest {
    AS_STAGED,
    OTHER_COMMENT,
    OTHER_COLUMNS,
    OTHER_PROPERTIES,
    /** Another location under the staging location, with the staging table's id. */
    OTHER_LOCATION
  }

  /** Surface-specific {@code createStagingTable} RPC. */
  protected abstract StagingHandle createStaging(
      ServerConfig config, String catalog, String schema, String name) throws Exception;

  /** Surface-specific {@code createTable} RPC that finalizes a managed table from a staging. */
  protected FinalizedTable finalizeManagedTable(
      ServerConfig config, StagingHandle staging, String name) throws Exception {
    return finalizeManagedTable(config, staging, name, CreateRequest.AS_STAGED);
  }

  /**
   * As {@link #finalizeManagedTable(ServerConfig, StagingHandle, String)}, with {@code request}.
   */
  protected abstract FinalizedTable finalizeManagedTable(
      ServerConfig config, StagingHandle staging, String name, CreateRequest request)
      throws Exception;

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

  /** Asserts {@code executable} fails with {@code errorCode} in this surface's error dialect. */
  protected abstract void assertErrorInSurfaceFormat(
      Executable executable, ErrorCode errorCode, String containsMessage);

  /**
   * Test that attempting to create a managed table from another user's staging table fails with
   * PERMISSION_DENIED error.
   *
   * <p>This test validates that the ownership check in staging table commit properly prevents users
   * from creating tables from staging locations they don't own. It then checks that only User A's
   * resent create, while User A still owns the table, gets the created table back.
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

    // Staged before the table exists, and so for the same name.
    StagingHandle unrelated =
        createStaging(
            userAConfig, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);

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

    // Step 6: User A resends the create, as when the first response was lost, and gets the table
    // the first attempt created. Any other create of that name still conflicts.
    assertThat(finalizeManagedTable(userAConfig, staging, TestUtils.TABLE_NAME))
        .isEqualTo(finalized);
    String exists = "Table already exists";
    assertErrorInSurfaceFormat(
        () -> finalizeManagedTable(userBConfig, staging, TestUtils.TABLE_NAME),
        ErrorCode.TABLE_ALREADY_EXISTS,
        exists);
    assertErrorInSurfaceFormat(
        () -> finalizeManagedTable(userAConfig, unrelated, TestUtils.TABLE_NAME),
        ErrorCode.TABLE_ALREADY_EXISTS,
        exists);
    assertErrorInSurfaceFormat(
        () -> finalizeManagedTable(userAConfig, staging, "other_name"),
        ErrorCode.FAILED_PRECONDITION,
        "Staging table already committed");
    // A resend that differs from the table in any one part conflicts too.
    for (CreateRequest request : CreateRequest.values()) {
      if (request != CreateRequest.AS_STAGED) {
        assertErrorInSurfaceFormat(
            () -> finalizeManagedTable(userAConfig, staging, TestUtils.TABLE_NAME, request),
            ErrorCode.TABLE_ALREADY_EXISTS,
            exists);
      }
    }
    // Once the table has another owner, User A can no longer read it, and the resend conflicts.
    TablesApi adminTablesApi = new TablesApi(adminApiClient);
    adminTablesApi.updateTable(TestUtils.TABLE_FULL_NAME, new UpdateTable().owner(userBEmail));
    assertErrorInSurfaceFormat(
        () -> finalizeManagedTable(userAConfig, staging, TestUtils.TABLE_NAME),
        ErrorCode.TABLE_ALREADY_EXISTS,
        exists);
    // An update ends it for good: with User A the owner again the table reads as it was
    // created, but it has been updated since.
    adminTablesApi.updateTable(TestUtils.TABLE_FULL_NAME, new UpdateTable().owner(userAEmail));
    assertErrorInSurfaceFormat(
        () -> finalizeManagedTable(userAConfig, staging, TestUtils.TABLE_NAME),
        ErrorCode.TABLE_ALREADY_EXISTS,
        exists);
    // So does a commit, here to a second table: its resend is answered only before the commit.
    String committedName = "committed_table";
    StagingHandle committedStaging =
        createStaging(userAConfig, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, committedName);
    FinalizedTable committed = finalizeManagedTable(userAConfig, committedStaging, committedName);
    assertThat(finalizeManagedTable(userAConfig, committedStaging, committedName))
        .isEqualTo(committed);
    new DeltaCommitsApi(TestUtils.createApiClient(userAConfig))
        .commit(
            new DeltaCommit()
                .tableId(committed.tableId())
                .tableUri(committed.storageLocation())
                .commitInfo(
                    new DeltaCommitInfo()
                        .version(1L)
                        .fileName("file1")
                        .fileSize(100L)
                        .timestamp(1700000001L)
                        .fileModificationTimestamp(1700000001L)));
    assertErrorInSurfaceFormat(
        () -> finalizeManagedTable(userAConfig, committedStaging, committedName),
        ErrorCode.TABLE_ALREADY_EXISTS,
        exists);

    // Step 7: a dropped table is not created again. Its location waits for storage cleanup,
    // which the create is checked against.
    adminTablesApi.deleteTable(TestUtils.TABLE_FULL_NAME);
    assertDeniedInSurfaceFormat(
        () -> finalizeManagedTable(userAConfig, staging, TestUtils.TABLE_NAME),
        "overlaps pending storage cleanup");
    TestUtils.assertApiException(
        () ->
            adminTablesApi.getTable(
                TestUtils.TABLE_FULL_NAME, null, null, /* includeBrowse= */ false),
        ErrorCode.TABLE_NOT_FOUND,
        TestUtils.TABLE_FULL_NAME);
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
}
