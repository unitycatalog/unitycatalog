package io.unitycatalog.server.auth;

import io.unitycatalog.server.auth.annotation.AuthorizeExpression;

/**
 * Shared {@link AuthorizeExpression} string constants.
 *
 * <p>When the same logical operation is exposed through multiple endpoints (e.g. the UC REST API
 * and the UC Delta API both vending table credentials), each endpoint's
 * {@code @AuthorizeExpression} must grant identical access -- otherwise a caller's permissions
 * depend on which URL they happen to hit. Extracting the expression here makes the two sites share
 * a single source of truth, so drift becomes a compile-time impossibility instead of a runtime
 * surprise.
 *
 * <p>Convention: each constant is named {@code <ACTION>_<RESOURCE>} (e.g. {@link
 * #VEND_TABLE_CREDENTIAL}) to describe the authorized operation, not the endpoint. Add new
 * constants here whenever a second call site needs the same policy.
 */
public final class AuthorizeExpressions {

  private AuthorizeExpressions() {}

  /** Metastore admins can transfer ownership without permission to change other metadata. */
  public static final String UPDATE_OWNER =
      """
      #owner != null && #new_name == null && #comment == null &&
      (#properties == null || #properties.isEmpty()) &&
      #authorize(#principal, #metastore, OWNER)
      """;

  /**
   * SCIM provisioning: metastore OWNER, or an IdP's SCIM token from {@code bin/uc-admin-token}
   * ({@code #scim_token}), which is accepted only on the SCIM API.
   */
  public static final String SCIM_PROVISIONING =
      "#scim_token || #authorize(#principal, #metastore, OWNER)";

  /** Catalog BROWSE permits discovery of the catalog and its descendants without usage grants. */
  public static final String BROWSE_CATALOG = "#authorize(#principal, #catalog, BROWSE)";

  /**
   * Authorization policy for reading table metadata and filtering table listings. Metastore admin
   * and catalog OWNER/MANAGE pass unconditionally; schema OWNER/MANAGE needs catalog {@code
   * USE_CATALOG}; other callers need {@code USE_SCHEMA} + {@code USE_CATALOG} plus {@code OWNER},
   * {@code MANAGE}, or {@code SELECT} on the table. With strict privilege checks disabled, {@code
   * MODIFY} also permits metadata access. {@code READ_METADATA} at metastore or catalog scope needs
   * no usage grants; schema scope needs {@code USE_CATALOG}, and table scope needs both usage
   * grants.
   */
  // TODO(#2024): Remove the MODIFY fallback when the migration flag is removed.
  public static final String GET_TABLE =
      """
      #authorizeAny(#principal, #metastore, OWNER, READ_METADATA) ||
      #authorizeAny(#principal, #catalog, OWNER, MANAGE, READ_METADATA) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE, READ_METADATA)) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorize(#principal, #schema, USE_SCHEMA) &&
          (#authorizeAny(#principal, #table, OWNER, MANAGE, SELECT, READ_METADATA) ||
              (!#strict_privilege_checks && #authorize(#principal, #table, MODIFY))))
      """;

  /** Checking a table name also permits discovery through BROWSE on its catalog. */
  public static final String CHECK_TABLE_EXISTS = "(" + GET_TABLE + ") || " + BROWSE_CATALOG;

  /**
   * Catalog-level read access: metastore admin, or {@code OWNER}/{@code MANAGE}/{@code USE_CATALOG}
   * on the catalog, or {@code READ_METADATA} on the metastore or catalog. Shared by the catalog
   * get/list endpoints and the Delta/Iceberg config endpoints.
   */
  public static final String GET_CATALOG =
      """
      #authorizeAny(#principal, #metastore, OWNER, READ_METADATA) ||
      #authorizeAny(#principal, #catalog, OWNER, MANAGE, USE_CATALOG, READ_METADATA)
      """;

  /**
   * Schema-level read access: metastore admin, catalog {@code OWNER}/{@code MANAGE}, or schema
   * {@code OWNER}/{@code MANAGE}/{@code USE_SCHEMA} with catalog {@code USE_CATALOG}. Used as the
   * get-schema gate and the list-schemas/namespaces response filter (listing and reading grant the
   * same access). {@code READ_METADATA} on the metastore or catalog needs no usage grants; on the
   * schema it needs {@code USE_CATALOG}.
   */
  public static final String GET_SCHEMA =
      """
      #authorizeAny(#principal, #metastore, OWNER, READ_METADATA) ||
      #authorizeAny(#principal, #catalog, OWNER, MANAGE, READ_METADATA) ||
      (#authorizeAny(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE, USE_SCHEMA, READ_METADATA))
      """;

  /** Function metadata access, shared by get and list filtering. */
  public static final String GET_FUNCTION =
      """
      #authorizeAny(#principal, #metastore, OWNER, READ_METADATA) ||
      #authorizeAny(#principal, #catalog, OWNER, MANAGE, READ_METADATA) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE, READ_METADATA)) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorize(#principal, #schema, USE_SCHEMA) &&
          #authorizeAny(#principal, #function, OWNER, MANAGE, EXECUTE, READ_METADATA))
      """;

  /**
   * Catalog tier for creating a schema: catalog {@code OWNER}, or {@code USE_CATALOG} + {@code
   * CREATE_SCHEMA}. {@link #CREATE_SCHEMA_WITH_STORAGE_ROOT} wraps it for the create endpoints.
   */
  public static final String CREATE_SCHEMA =
      """
      #authorize(#principal, #catalog, OWNER) ||
      #authorizeAll(#principal, #catalog, USE_CATALOG, CREATE_SCHEMA)
      """;

  /**
   * Create-schema policy of UC REST {@code createSchema} and Iceberg REST {@code createNamespace}
   * (whose {@code location} property is the storage root): the {@link #CREATE_SCHEMA} catalog tier
   * plus, when a {@code storage_root} is supplied, {@code OWNER}/{@code CREATE_MANAGED_STORAGE} on
   * the covering (non-overlapping) external location. Mirrors the createCatalog storage-root gate.
   */
  public static final String CREATE_SCHEMA_WITH_STORAGE_ROOT =
      "("
          + CREATE_SCHEMA
          + """
          ) &&
          (#storage_root == null ||
           (#no_overlap_with_data_securable &&
            #external_location != null &&
            #authorizeAny(#principal, #external_location, OWNER, CREATE_MANAGED_STORAGE)))
          """;

  /**
   * Schema-level mutation policy: catalog OWNER/MANAGE, or {@code USE_CATALOG} + schema
   * OWNER/MANAGE. Metastore admin alone is intentionally not sufficient for ordinary metadata
   * updates or deletion. Shared by the UC REST {@code updateSchema}/{@code deleteSchema} and the
   * Iceberg REST {@code updateNamespaceProperties}/{@code dropNamespace} endpoints (updating and
   * dropping a schema require the same privilege). Schema grant updates also reuse this policy.
   */
  public static final String UPDATE_SCHEMA =
      """
      #authorizeAny(#principal, #catalog, OWNER, MANAGE) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE))
      """;

  /** Deleting a schema requires the same privilege as {@link #UPDATE_SCHEMA}. */
  public static final String DELETE_SCHEMA = UPDATE_SCHEMA;

  /**
   * Authorization policy for creating a staging table (UC REST {@code POST /staging-tables} and UC
   * Delta API {@code createStagingTable}), and the namespace checks for Iceberg {@code
   * registerTable}. Catalog {@code USE_CATALOG}/{@code OWNER} plus either schema {@code OWNER} or
   * schema {@code USE_SCHEMA}+{@code CREATE_TABLE}. Catalog OWNER alone is not sufficient.
   */
  public static final String CREATE_STAGING_TABLE =
      """
      (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG)
        && #authorize(#principal, #schema, OWNER)) ||
      (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG)
        && #authorizeAll(#principal, #schema, USE_SCHEMA, CREATE_TABLE))
      """;

  /**
   * Adoption requires location ownership or CREATE_MANAGED_STORAGE, READ_FILES, and WRITE_FILES.
   */
  public static final String REGISTER_ICEBERG_STORAGE =
      """
      #authorize(#principal, #external_location, OWNER) ||
      #authorizeAll(#principal, #external_location, CREATE_MANAGED_STORAGE, READ_FILES, WRITE_FILES)
      """;

  /**
   * Catalog and schema checks shared by {@link #CREATE_TABLE} and {@link #CREATE_EXTERNAL_TABLE}:
   * catalog {@code USE_CATALOG}/{@code OWNER} plus either schema {@code OWNER} or schema {@code
   * USE_SCHEMA}+{@code CREATE_TABLE}.
   */
  private static final String CREATE_TABLE_NAMESPACE =
      """
      #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
      (#authorize(#principal, #schema, OWNER) ||
        #authorizeAll(#principal, #schema, USE_SCHEMA, CREATE_TABLE))
      """;

  /**
   * External-table storage checks shared by {@link #CREATE_TABLE} and {@link
   * #CREATE_EXTERNAL_TABLE}: the path must not overlap a data securable, and a covering external
   * location (when one resolves) requires {@code OWNER} or {@code CREATE_EXTERNAL_TABLE}.
   */
  private static final String EXTERNAL_TABLE_STORAGE =
      """
      #no_overlap_with_data_securable &&
      (#external_location == null ||
        #authorizeAny(#principal, #external_location, OWNER, CREATE_EXTERNAL_TABLE))
      """;

  /**
   * Authorization policy for creating a table (UC REST {@code POST /tables} and UC Delta API {@code
   * createTable}). Catalog {@code USE_CATALOG}/{@code OWNER} plus either schema {@code OWNER} or
   * schema {@code USE_SCHEMA}+{@code CREATE_TABLE}. For EXTERNAL tables, the caller additionally
   * needs {@code OWNER}/{@code CREATE_EXTERNAL_TABLE} on the external location (if one resolves)
   * and the storage path must not overlap a data securable.
   *
   * <p>The {@code #table_type} SpEL variable is {@code 'MANAGED'} or {@code 'EXTERNAL'}, supplied
   * by the calling endpoint: a payload field for Delta ({@code @AuthorizeKey(key = "table-type")}),
   * or a value derived by the Iceberg {@code *TableTypeExtractor} for the REST create and
   * staged-commit paths.
   */
  public static final String CREATE_TABLE =
      CREATE_TABLE_NAMESPACE
          + " && (#table_type != 'EXTERNAL' || ("
          + EXTERNAL_TABLE_STORAGE
          + "))";

  /**
   * Authorization policy for the external-table branch of {@link #CREATE_TABLE}: the same catalog
   * and schema checks, plus the external storage checks. Used by Iceberg {@code
   * loadExternalStagedTableCredentials}, which renews credentials for a staged external create
   * whose table is not registered yet, so the call is authorized as creating that table.
   */
  public static final String CREATE_EXTERNAL_TABLE =
      CREATE_TABLE_NAMESPACE + " && (" + EXTERNAL_TABLE_STORAGE + ")";

  /**
   * Authorization policy for updating / committing to a table (UC REST {@code
   * DeltaCommitsService.postCommit} and the Delta {@code updateTable}). The Delta {@code POST
   * /tables/{name}} endpoint covers both metadata-only updates (properties, columns, comment,
   * protocol, domain metadata) and CCv2 commits, so the privilege bundle is the same as the UC REST
   * commit path: USE_CATALOG on catalog, USE_SCHEMA on schema, and both SELECT and MODIFY on the
   * table (OWNER satisfies each tier). SELECT is required alongside MODIFY because a writer must
   * also be able to read the table it commits to.
   */
  public static final String UPDATE_TABLE =
      """
      #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
      #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
      (#authorize(#principal, #table, OWNER) ||
          #authorizeAll(#principal, #table, SELECT, MODIFY))
      """;

  /**
   * Iceberg {@code updateTable} ({@code POST /tables/{table}}) policy for this dual-purpose
   * endpoint: a staged-create commit ({@code #staged_create}, an {@code assert-create} requirement)
   * is authorized exactly as {@link #CREATE_TABLE}; any other commit as {@link #UPDATE_TABLE}. The
   * handler binds the {@code TABLE} resource key with {@code skipWhen = "staged_create"}, so it is
   * not resolved for a staged create (no table row exists yet) and the two branches key on {@code
   * #table} or not without one shape's resolution failing the other.
   */
  public static final String UPDATE_ICEBERG_TABLE =
      "#staged_create ? (" + CREATE_TABLE + ") : (" + UPDATE_TABLE + ")";

  /**
   * Authorization policy for deleting a table, shared by the UC REST, UC Delta API, and Iceberg
   * REST delete endpoints. Metastore admin alone is intentionally not sufficient -- the caller must
   * hold OWNER/MANAGE in the catalog / schema / table hierarchy, with usage above that scope. Table
   * ownership and grant updates also reuse this policy; the ownership PATCH adds a separate
   * metastore-admin alternative.
   */
  public static final String DELETE_TABLE =
      """
      #authorizeAny(#principal, #catalog, OWNER, MANAGE) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE)) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorize(#principal, #schema, USE_SCHEMA) &&
          #authorizeAny(#principal, #table, OWNER, MANAGE))
      """;

  /** Function deletion and grant changes, with usage required above the management scope. */
  public static final String UPDATE_FUNCTION =
      """
      #authorizeAny(#principal, #catalog, OWNER, MANAGE) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE)) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorize(#principal, #schema, USE_SCHEMA) &&
          #authorizeAny(#principal, #function, OWNER, MANAGE))
      """;

  /** Volume metadata updates, deletion, and grant changes. File access has separate checks. */
  public static final String UPDATE_VOLUME =
      """
      #authorizeAny(#principal, #catalog, OWNER, MANAGE) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE)) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorize(#principal, #schema, USE_SCHEMA) &&
          #authorizeAny(#principal, #volume, OWNER, MANAGE))
      """;

  /**
   * Model metadata updates, deletion, and grant changes. Publication and file access have separate
   * checks.
   */
  public static final String UPDATE_REGISTERED_MODEL =
      """
      #authorizeAny(#principal, #catalog, OWNER, MANAGE) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE)) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorize(#principal, #schema, USE_SCHEMA) &&
          #authorizeAny(#principal, #registered_model, OWNER, MANAGE))
      """;

  /**
   * Authorization policy for renaming a table. Rename requires permission to delete the existing
   * table name as well as permission to create the new name in the same schema.
   */
  public static final String RENAME_TABLE =
      "("
          + DELETE_TABLE
          + """
          ) &&
          (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
            #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
            #authorizeAny(#principal, #schema, OWNER, CREATE_TABLE))
          """;

  /**
   * Authorization policy for vending table credentials. Admin-above-the-table privileges on their
   * own are not sufficient; the caller must have an explicit table-level privilege matching the
   * requested operation. {@code READ} needs OWNER or SELECT; {@code READ_WRITE} needs OWNER, or
   * both SELECT and MODIFY.
   */
  public static final String VEND_TABLE_CREDENTIAL =
      """
      #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
      #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
      (#operation == 'READ'
          ? #authorizeAny(#principal, #table, OWNER, SELECT)
          : (#authorize(#principal, #table, OWNER) ||
              #authorizeAll(#principal, #table, SELECT, MODIFY)))
      """;

  /**
   * Volume credentials require parent usage. Reads need OWNER or READ_VOLUME; writes need OWNER or
   * both READ_VOLUME and WRITE_VOLUME.
   */
  public static final String VEND_VOLUME_CREDENTIAL =
      """
      #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
      #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
      (#operation == 'READ_VOLUME'
          ? #authorizeAny(#principal, #volume, OWNER, READ_VOLUME)
          : (#authorize(#principal, #volume, OWNER) ||
              #authorizeAll(#principal, #volume, READ_VOLUME, WRITE_VOLUME)))
      """;

  /**
   * Iceberg credentials require the read permissions in {@link #VEND_TABLE_CREDENTIAL}. With strict
   * checks disabled, metastore or catalog ownership, schema ownership with {@code USE_CATALOG}, or
   * {@code MODIFY} with both usage grants also permits credentials. {@code READ_METADATA} or {@code
   * MANAGE} alone does not permit credentials.
   */
  // TODO(#2024): Reuse VEND_TABLE_CREDENTIAL with a fixed READ operation after removing the flag.
  public static final String VEND_ICEBERG_TABLE_CREDENTIAL =
      """
      #strict_privilege_checks ? (
        #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
        #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
        #authorizeAny(#principal, #table, OWNER, SELECT)
      ) : (
        #authorize(#principal, #metastore, OWNER) ||
        #authorize(#principal, #catalog, OWNER) ||
        (#authorize(#principal, #catalog, USE_CATALOG) && #authorize(#principal, #schema, OWNER)) ||
        (#authorize(#principal, #catalog, USE_CATALOG) &&
            #authorize(#principal, #schema, USE_SCHEMA) &&
            #authorizeAny(#principal, #table, OWNER, SELECT, MODIFY))
      )
      """;

  /**
   * Require USE_CATALOG and USE_SCHEMA, plus (model OWNER or CREATE_MODEL_VERSION). Catalog and
   * schema ownership replace the usage check for the object they own.
   */
  public static final String CREATE_MODEL_VERSION =
      """
      #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
      #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
      #authorizeAny(#principal, #registered_model, OWNER, CREATE_MODEL_VERSION)
      """;

  /**
   * Authorization policy for the {@code get*Authorization} (permission read) endpoints. These
   * endpoints check authorization themselves and tailor the response based on whether the principal
   * can view all grants, so the only requirement here is that the caller is authenticated.
   */
  public static final String GET_RESOURCE_AUTHORIZATION = "#principal != null";
}
