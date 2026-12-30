package io.unitycatalog.spark

import java.net.URI
import java.util
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.convert.ImplicitConversions._
import scala.collection.mutable.ArrayBuffer
import scala.language.existentials
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import io.unitycatalog.client.api.{SchemasApi, TablesApi}
import io.unitycatalog.client.auth.TokenProvider
import io.unitycatalog.client.model.{
  TableInfo => UCTableInfo,
  _
}
import io.unitycatalog.client.retry.JitterDelayRetryPolicy
import io.unitycatalog.client.{ApiClient, ApiException}
import io.unitycatalog.hadoop.UCCredentialHadoopConfs
import io.unitycatalog.hadoop.UCCredentialHadoopConfs.{PathOperation, TableOperation}
import io.unitycatalog.hadoop.internal.UCHadoopConfConstants
import io.unitycatalog.spark.auth.AuthConfigUtils
import io.unitycatalog.spark.compat.SparkCatalogCompatibility
import io.unitycatalog.spark.utils.OptionsUtil
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{NamespaceAlreadyExistsException, NoSuchNamespaceException, NoSuchTableException, TableAlreadyExistsException, ViewAlreadyExistsException}
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType, CatalogUtils}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.sparkproject.guava.base.Preconditions

/**
 * A Spark catalog plugin to get/manage tables in Unity Catalog.
 */
class UCSingleCatalog
  extends StagingTableCatalog
  with SupportsNamespaces
  with UCSingleCatalogViewSupport
  with Logging {

  private[this] var uri: URI = null
  private[this] var tokenProvider: TokenProvider = null
  private[this] var renewCredEnabled: Boolean = false
  private[this] var credScopedFsEnabled: Boolean = true
  private[spark] var vendPathCredentialsEnabled: Boolean = OptionsUtil.DEFAULT_VEND_PATH_CREDENTIALS_ENABLED
  private[this] var apiClient: ApiClient = null;
  private[this] var tablesApi: TablesApi = null

  // TODO: move this Delta loading logic into a separate base class DeltaSupport

  // When true, callers that target managed Delta tables skip the legacy UC staging step here and
  // let the Delta catalog stage the table via the UC Delta API instead.
  private[this] var deltaRestApiEnabled: Boolean = false

  // Set to true after the bundled Delta library successfully loads in `initialize`. Used
  // (alongside `deltaRestApiEnabled` and a Delta version check) to decide whether managed
  // Delta creates can take the new path.
  private[this] var deltaCatalogLoaded: Boolean = false

  // The connector keeps two references to the catalog underneath:
  //
  //   - `delegate` is the *outermost* `TableCatalog` the connector exposes for table
  //     operations. When DeltaCatalog is on the classpath it wraps `ucProxy` via
  //     `DelegatingCatalogExtension`, so Delta can intercept managed / external Delta-table
  //     create / load paths and add Delta-specific behavior. When DeltaCatalog is not on the
  //     classpath, `delegate` is set to `ucProxy` itself so non-Delta table paths still work.
  //
  //   - `ucProxy` is the underlying UC REST client wrapped as a Spark `RelationCatalog`. It
  //     is always the real `UCProxy` instance so we can route view operations directly. Delta
  //     has no role in view handling, so view-side methods (`createView` / `loadView` /
  //     `dropView` / `listViews`) bypass `delegate` and call `ucProxy` directly, avoiding the
  //     need to unwrap the `DelegatingCatalogExtension` chain.
  // Protected so the per-Spark-version `UCSingleCatalogViewSupport` trait can read them.
  @volatile protected[spark] var delegate: TableCatalog = null
  @volatile protected[spark] var ucProxy: UCProxy = null

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    val urlStr = options.get(OptionsUtil.URI)
    Preconditions.checkArgument(urlStr != null,
      "uri must be specified for Unity Catalog '%s'", name)
    uri = new URI(urlStr)
    tokenProvider = TokenProvider.create(AuthConfigUtils.buildAuthConfigs(options));
    renewCredEnabled = options.getBoolean(
      OptionsUtil.RENEW_CREDENTIAL_ENABLED, OptionsUtil.DEFAULT_RENEW_CREDENTIAL_ENABLED)
    credScopedFsEnabled = options.getBoolean(
      OptionsUtil.CRED_SCOPED_FS_ENABLED, OptionsUtil.DEFAULT_CRED_SCOPED_FS_ENABLED)
    vendPathCredentialsEnabled = options.getBoolean(
      OptionsUtil.VEND_PATH_CREDENTIALS_ENABLED, OptionsUtil.DEFAULT_VEND_PATH_CREDENTIALS_ENABLED)
    val serverSidePlanningEnabled = options.getBoolean(
      OptionsUtil.SERVER_SIDE_PLANNING_ENABLED, OptionsUtil.DEFAULT_SERVER_SIDE_PLANNING_ENABLED)
    deltaRestApiEnabled = options.getBoolean(
      OptionsUtil.DELTA_API_ENABLED, OptionsUtil.DEFAULT_DELTA_API_ENABLED)

    apiClient = ApiClientFactory.createApiClient(
      JitterDelayRetryPolicy.builder().build(),uri, tokenProvider)
    tablesApi = new TablesApi(apiClient)
    ucProxy = new UCProxy(uri, tokenProvider, renewCredEnabled, credScopedFsEnabled,
      serverSidePlanningEnabled, apiClient, tablesApi)
    ucProxy.initialize(name, options)
    if (UCSingleCatalog.LOAD_DELTA_CATALOG.get()) {
      try {
        delegate = Class.forName("org.apache.spark.sql.delta.catalog.DeltaCatalog")
          .getDeclaredConstructor().newInstance().asInstanceOf[TableCatalog]
        delegate.asInstanceOf[DelegatingCatalogExtension].setDelegateCatalog(ucProxy)
        delegate.initialize(name, AuthConfigUtils.withAuthCatalogUri(options))
        UCSingleCatalog.DELTA_CATALOG_LOADED.set(true)
        deltaCatalogLoaded = true
      } catch {
        case e: ClassNotFoundException =>
          logWarning("DeltaCatalog is not available in the classpath", e)
          delegate = ucProxy
      }
    } else {
      delegate = ucProxy
    }
  }

  /**
   * The catalog to route `SupportsNamespaces` operations to.
   *
   * Both possible values of `delegate` are a `SupportsNamespaces`: when DeltaCatalog is on the
   * classpath `delegate` is a `DelegatingCatalogExtension` (a `SupportsNamespaces` via
   * `CatalogExtension`), and when it is absent `delegate` is `ucProxy` itself (a plain
   * `TableCatalog with SupportsNamespaces`). So we can cast unconditionally.
   */
  private def namespaceCatalog: SupportsNamespaces = delegate.asInstanceOf[SupportsNamespaces]

  /** See [[DeltaVersionUtils.isDeltaRestApiReady]] for the predicate. */
  private def shouldUseDeltaAPI: Boolean =
    DeltaVersionUtils.isDeltaRestApiReady(deltaCatalogLoaded, deltaRestApiEnabled)

  /**
   * Like [[shouldUseDeltaAPI]], but reads `deltaRestApi.enabled` from the live session conf
   * (`spark.sql.catalog.<name>.deltaRestApi.enabled`), the same place Delta's commit client reads
   * it when it commits, and falls back to the value captured in `initialize` when the session
   * does not set it. A change of the setting after the catalog is initialized is honored.
   */
  private def shouldUseDeltaAPIAtCommit: Boolean = {
    val liveEnabled = SparkSession.getActiveSession.flatMap(
      _.conf.getOption(s"spark.sql.catalog.${name()}.${OptionsUtil.DELTA_API_ENABLED}"))
      .map(_.trim.toBoolean)
      .getOrElse(deltaRestApiEnabled)
    DeltaVersionUtils.isDeltaRestApiReady(deltaCatalogLoaded, liveEnabled)
  }

  /** Session default format (`spark.sql.sources.default`). */
  private def sessionDefaultProvider: String =
    SQLConf.get.getConf(SQLConf.DEFAULT_DATA_SOURCE_NAME)

  /**
   * Returns true when the effective provider is `delta` -- i.e. `USING delta`, or no `USING`
   * clause while `spark.sql.sources.default` resolves to delta. Unlike Spark's built-in
   * `V2SessionCatalog`, a named V2 catalog receives no `provider` property when `USING` is
   * omitted, so we apply the same default-source fallback Spark itself uses.
   */
  private def hasDeltaProvider(properties: util.Map[String, String]): Boolean =
    Option(properties.get(TableCatalog.PROP_PROVIDER))
      .getOrElse(sessionDefaultProvider)
      .equalsIgnoreCase("delta")

  /** Ensures `provider` is present using the same resolution as {@link #hasDeltaProvider}. */
  private def withMaterializedProvider(
      properties: util.Map[String, String]): util.Map[String, String] = {
    if (properties.containsKey(TableCatalog.PROP_PROVIDER)) {
      properties
    } else {
      val augmented = new util.HashMap[String, String](properties)
      augmented.put(
        TableCatalog.PROP_PROVIDER,
        Option(properties.get(TableCatalog.PROP_PROVIDER)).getOrElse(sessionDefaultProvider))
      augmented
    }
  }

  /**
   * REPLACE / CREATE OR REPLACE delegation gate.
   *
   *   - Delegate when: UC Delta API is wired in AND request specifies Delta provider.
   *   - Existing-table validation (MANAGED, Delta, catalog-managed) is enforced by the
   *     Delta-side `buildReplaceProps` after loading; we do not pre-check it here.
   *   - Non-Delta REPLACE stays on the legacy path; its rejection error is unchanged.
   */
  private def shouldDelegateReplaceToDeltaApi(properties: util.Map[String, String]): Boolean =
    shouldUseDeltaAPI && hasDeltaProvider(properties)

  /**
   * Returns the properties UC should pass to the Delta catalog delegate for a managed Delta
   * CREATE / CTAS. Runs {@link #validateAndDefaultManagedDeltaCreateProperties} on the input
   * first. When the UC Delta API path is ready, we skip UC's legacy `createStagingTable` and
   * pass the validated properties through untouched -- the Delta catalog stages and finalizes
   * via the UC Delta API. Otherwise we fall back to the legacy staging path so older Delta
   * builds keep working.
   */
  private def managedDeltaCreatePropsForDelegate(
      ident: Identifier,
      properties: util.Map[String, String]): util.Map[String, String] = {
    // Materialize the effective provider (same resolution as `hasDeltaProvider`) so the Delta
    // delegate and `UCProxy.createTable`'s `requireProviderSpecified` see an explicit `provider`.
    val withProvider = withMaterializedProvider(properties)
    val validated = validateAndDefaultManagedDeltaCreateProperties(withProvider)
    if (shouldUseDeltaAPI) validated
    else stageManagedDeltaTableAndGetProps(ident, validated)
  }

  override def name(): String = delegate.name()

  /** Names without a schema resolve against schema `default`, as in Spark's session catalog. */
  override def defaultNamespace(): Array[String] = Array("default")

  override def listTables(namespace: Array[String]): Array[Identifier] = delegate.listTables(namespace)

  override def loadTable(ident: Identifier): Table = {
    requireAddressableTableNameOrPathTable(ident)
    delegate.loadTable(ident)
  }

  override def loadTable(ident: Identifier, version: String): Table = {
    requireAddressableTableNameOrPathTable(ident)
    delegate.loadTable(ident, version)
  }

  override def loadTable(ident: Identifier, timestamp: Long): Table = {
    requireAddressableTableNameOrPathTable(ident)
    delegate.loadTable(ident, timestamp)
  }

  // Spark resolves write targets (INSERT / UPDATE / DELETE / MERGE) through this overload.
  override def loadTable(
      ident: Identifier,
      writePrivileges: util.Set[TableWritePrivilege]): Table = {
    requireAddressableTableNameOrPathTable(ident)
    val previousIntent = UCSingleCatalog.WRITE_INTENT.get()
    UCSingleCatalog.WRITE_INTENT.set(true)
    try {
      delegate.loadTable(ident, writePrivileges)
    } finally {
      UCSingleCatalog.WRITE_INTENT.set(previousIntent)
    }
  }

  /**
   * Prevents file-format path identifiers (for example, `parquet`.`s3://bucket/path`) from reaching
   * catalog delegates that interpret them as Unity Catalog table names. Reporting these identifiers
   * as missing lets Spark's SQL-on-file resolution handle them instead.
   *
   * Delta and Iceberg path identifiers remain delegated so DeltaCatalog can resolve
   * `delta.`path`` via `loadPathTable` and `iceberg.`path`` via `newIcebergPathTable`.
   * An empty namespace, as in `<catalog>.t`, is reported as `NoSuchTableException` rather than
   * rejected, because that is the only exception Spark treats as a missing table. Nested
   * namespaces fail with [[UCSingleCatalog.checkSingleLevelNamespace]] on load so they are not
   * mistaken for a missing table.
   */
  private def requireAddressableTableNameOrPathTable(ident: Identifier): Unit = {
    if (isDeltaOrIcebergPath(ident)) {
      return
    }
    if (ident.namespace().isEmpty) {
      throw new NoSuchTableException(ident)
    }
    UCSingleCatalog.checkSingleLevelNamespace(ident.namespace())
    if (!UCSingleCatalog.isAddressableTableName(ident)) {
      throw new NoSuchTableException(ident)
    }
  }

  /**
   * Parquet-style path identifiers are absent (so Spark can fall through to SQL-on-file). A name
   * without a schema is absent too, since Delta's own UC client rejects it when the Delta API is
   * enabled. Nested names still go to the delegate: Delta rejects them client-side with
   * IllegalArgumentException, which Spark DROP/EXISTS tests expect. Do not throw
   * [[UCSingleCatalog.checkSingleLevelNamespace]] here.
   */
  override def tableExists(ident: Identifier): Boolean = {
    if (ident.namespace().isEmpty) {
      false
    } else if (!isDeltaOrIcebergPath(ident) && ident.namespace().length == 1 &&
        !UCSingleCatalog.isAddressableTableName(ident)) {
      false
    } else {
      // With the Delta REST API on, `DeltaCatalog.tableExists` asks Delta's UC client, which also
      // reports view rows, so recheck them the way `UCProxy.loadTable` does. This covers a schema
      // named `delta` or `iceberg` too. A real path or nested name is not addressable, so
      // `getUCTableLike` skips the call for it.
      delegate.tableExists(ident) && !(deltaRestApiEnabled && isHiddenViewLike(ident))
    }
  }

  /**
   * True for a view-like row that the table surface does not load as a table on this Spark
   * version. `tableExists` must be false for it: Spark's `DROP TABLE` otherwise calls `dropTable`,
   * which returns false for such rows, and reports success without dropping anything instead of
   * raising `WRONG_COMMAND_FOR_OBJECT_TYPE` or "table not found".
   */
  private def isHiddenViewLike(ident: Identifier): Boolean =
    ucProxy.getUCTableLike(ident).exists(t => ucProxy.hideFromTableListing(t.getTableType))

  /** Matches DeltaCatalog's `hasDeltaNamespace` / `hasIcebergNamespace` path-table probe. */
  private def isDeltaOrIcebergPath(ident: Identifier): Boolean = {
    ident.namespace().length == 1 && (
      ident.namespace()(0).equalsIgnoreCase("delta") ||
        ident.namespace()(0).equalsIgnoreCase("iceberg"))
  }

  override def capabilities(): util.Set[TableCatalogCapability] = delegate.capabilities()

  override def createTable(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table = {
    val schema = CatalogV2UtilWithColumnMetadata.v2ColumnsToStructType(columns)
    UCSingleCatalog.checkSingleLevelNamespace(ident)
    if (!hasDeltaProvider(properties)) rejectGeneratedColumns(ident, columns)
    val hasExternalClause = properties.containsKey(TableCatalog.PROP_EXTERNAL)
    val hasLocationClause = properties.containsKey(TableCatalog.PROP_LOCATION)
    if (hasExternalClause && !hasLocationClause) {
      throw new ApiException("Cannot create EXTERNAL TABLE without location.")
    }

    if (UCSingleCatalog.isManagedTable(properties, ident)) {
      if (hasDeltaProvider(properties)) {
        // Managed Delta table
        val newProps = managedDeltaCreatePropsForDelegate(ident, properties)
        delegate.createTable(ident, schema, partitions, newProps)
      } else {
        // Managed (no LOCATION, no EXTERNAL) but not Delta: UC doesn't support non-Delta managed
        // tables. Surface the same friendly error the legacy staging path used to produce.
        throw new ApiException("Unity Catalog does not support non-Delta managed table.")
      }
    } else if (hasLocationClause) {
      val newProps = prepareExternalTableProperties(properties)
      delegate.createTable(ident, schema, partitions, newProps)
    } else {
      // Path-based identifiers (e.g. `delta`.`/tmp/foo`) fall through to the delegate.
      // TODO: for path-based tables, Spark should generate a location property using the qualified
      //       path string.
      delegate.createTable(ident, schema, partitions, properties)
    }
  }

  /**
   * Rejects generated and identity columns, which only Delta computes. Spark lets them through for
   * every format because DeltaCatalog declares support for them, and other formats would then never
   * compute these columns.
   */
  private def rejectGeneratedColumns(ident: Identifier, columns: Array[Column]): Unit = {
    val generated = columns.filter { column =>
      column.generationExpression() != null || column.identityColumnSpec() != null
    }
    if (generated.nonEmpty) {
      throw new ApiException(
        s"Generated and identity columns are only supported for Delta tables, but " +
          s"${UCSingleCatalog.fullTableNameForApi(name(), ident)} is not one: " +
          generated.map(_.name()).mkString(", "))
    }
  }

  /** Prepares properties for managed table creation (staging table + credentials). */
  private def stageManagedDeltaTableAndGetProps(
      ident: Identifier,
      properties: util.Map[String, String]): util.Map[String, String] = {
    // Get staging table location and table id from UC
    val createStagingTable = new CreateStagingTable()
      .catalogName(name())
      .schemaName(ident.namespace().head)
      .name(ident.name())
    val stagingTableInfo = try {
      tablesApi.createStagingTable(createStagingTable)
    } catch {
      case e: ApiException if UCSingleCatalog.isTableAlreadyExists(e) =>
        throw new TableAlreadyExistsException(ident)
      case e: ApiException if UCSingleCatalog.isNamespaceNotFound(e) =>
        throw new NoSuchNamespaceException(Array(name(), ident.namespace().head))
    }
    val stagingLocation = stagingTableInfo.getStagingLocation
    val stagingTableId = stagingTableInfo.getId

    val newProps = new util.HashMap[String, String]
    newProps.putAll(properties)
    newProps.put(TableCatalog.PROP_LOCATION, stagingTableInfo.getStagingLocation)
    // Set the UC-assigned table ID so Delta can preserve table identity.
    newProps.put(UCTableProperties.UC_TABLE_ID_KEY, stagingTableInfo.getId)
    // `PROP_IS_MANAGED_LOCATION` is used to indicate that the table location is not
    // user-specified but system-generated, which is exactly the case here.
    newProps.put(TableCatalog.PROP_IS_MANAGED_LOCATION, "true")

    val credentialProps = UCCredentialHadoopConfs
      .builder(uri.toString, CatalogUtils.stringToURI(stagingLocation).getScheme)
      .addAppVersions(ApiClientFactory.appEngineVersions())
      .tokenProvider(tokenProvider)
      .apiClient(apiClient)
      .enableCredentialRenewal(renewCredEnabled)
      .enableCredentialScopedFs(credScopedFsEnabled)
      .hadoopConf(UCSingleCatalog.sessionHadoopConf())
      .buildForTable(stagingTableId, TableOperation.READ_WRITE)
    UCSingleCatalog.setCredentialProps(newProps, credentialProps)
    newProps
  }

  /**
   * Validates and normalizes the user-supplied table properties for creating a new UC-managed
   * Delta table, returning the properties to pass downstream.
   *
   * In this path, UC expects the caller to provide only user-controlled properties. It rejects
   * properties that UC itself assigns during staging, such as the UC table ID and the
   * managed-location marker. The catalog-managed Delta feature flag is automatically turned on.
   */
  private def validateAndDefaultManagedDeltaCreateProperties(
      properties: util.Map[String, String]): util.Map[String, String] = {
    rejectSystemManagedProperties(properties)
    Option(properties.get(UCTableProperties.DELTA_CATALOG_MANAGED_KEY)) match {
      case None =>
        val augmented = new util.HashMap[String, String](properties)
        augmented.put(
          UCTableProperties.DELTA_CATALOG_MANAGED_KEY,
          UCTableProperties.DELTA_CATALOG_MANAGED_VALUE)
        augmented
      case Some(v) if v == UCTableProperties.DELTA_CATALOG_MANAGED_VALUE =>
        properties
      case Some(v) =>
        throw new ApiException(
          s"Invalid property value '$v' for '${UCTableProperties.DELTA_CATALOG_MANAGED_KEY}'. " +
            s"Must be '${UCTableProperties.DELTA_CATALOG_MANAGED_VALUE}'.")
    }
  }

  /**
   * Builds the property map for replacing an existing UC-managed Delta table.
   *
   * Instead of staging a brand-new managed table, this path starts from the current table metadata
   * returned by UC and prepares the properties needed to write back to that same managed table. It
   * preserves the catalog-managed marker, marks the location as system-managed, and vends fresh
   * READ_WRITE credentials for the existing table. It does not re-send the UC table ID as a
   * caller-provided property; Delta is expected to preserve the existing table identity from the
   * current snapshot during replace.
   */
  private def loadExistingManagedTablePropsForReplace(
      ident: Identifier,
      tableInfo: UCTableInfo,
      properties: util.Map[String, String],
      operation: String): util.Map[String, String] = {
    val fullTableName = UCSingleCatalog.fullTableNameForApi(name(), ident)

    // First, ensure the caller is not trying to override system-managed properties. Called
    // explicitly here (and again inside validateAndDefault below) so a system-managed override on
    // a REPLACE against a non-managed-Delta table still surfaces the precise error rather than
    // tripping the more generic "only supported for catalog-managed UC Delta tables" gate.
    rejectSystemManagedProperties(properties)
    // Second, make sure UC says this is an existing catalog-managed Delta table and that the
    // metadata we need to reuse it for replace (storage location and table ID) is present.
    if (!isCatalogManagedDeltaTable(tableInfo)) {
      throw new UnsupportedOperationException(
        s"$operation is only supported for catalog-managed UC Delta tables")
    }
    val tableLocation = tableInfo.getStorageLocation
    val tableId = tableInfo.getTableId
    if (tableLocation == null || tableLocation.isEmpty) {
      throw new ApiException(
        s"Invalid table metadata for $fullTableName: storageLocation must be set")
    }
    if (tableId == null || tableId.isEmpty) {
      throw new ApiException(
        s"Invalid table metadata for $fullTableName: tableId must be set")
    }
    // Third, build the properties Delta needs in order to write back to the current managed table.
    val existingProvider = tableInfo.getDataSourceFormat.getValue.toLowerCase(Locale.ROOT)
    Option(properties.get(TableCatalog.PROP_PROVIDER))
      .filterNot(_.equalsIgnoreCase(existingProvider))
      .foreach(provider => throw new ApiException(
        s"$operation is only supported for Unity Catalog managed Delta tables and requires " +
          s"USING DELTA. Cannot change table format from " +
          s"${existingProvider.toUpperCase(Locale.ROOT)} to " +
          s"${provider.toUpperCase(Locale.ROOT)} for $fullTableName."))
    // Deferred to here so the existing-table gate above can short-circuit for non-managed-Delta
    // REPLACE without paying the validate-default cost (and without auto-adding a Delta-only
    // property to a non-Delta property map).
    val validated = validateAndDefaultManagedDeltaCreateProperties(properties)
    val newProps = new util.HashMap[String, String]
    newProps.putAll(validated)
    newProps.put(TableCatalog.PROP_PROVIDER, existingProvider)
    // Location intentionally omitted; Delta resolves it from the existing table snapshot.
    newProps.put(TableCatalog.PROP_IS_MANAGED_LOCATION, "true")

    // Finally, vend fresh READ_WRITE credentials for the existing table location.
    val tableUriScheme = new Path(tableLocation).toUri.getScheme
    val credentialProps = UCCredentialHadoopConfs
      .builder(uri.toString, tableUriScheme)
      .addAppVersions(ApiClientFactory.appEngineVersions())
      .tokenProvider(tokenProvider)
      .apiClient(apiClient)
      .enableCredentialRenewal(renewCredEnabled)
      .enableCredentialScopedFs(credScopedFsEnabled)
      .hadoopConf(UCSingleCatalog.sessionHadoopConf())
      .buildForTable(tableId, TableOperation.READ_WRITE)
    UCSingleCatalog.setCredentialProps(newProps, credentialProps)
    newProps
  }

  private def rejectSystemManagedProperties(properties: util.Map[String, String]): Unit = {
    List(UCTableProperties.UC_TABLE_ID_KEY, TableCatalog.PROP_IS_MANAGED_LOCATION)
      .filter(properties.containsKey(_))
      .foreach(p => throw new ApiException(s"Cannot specify property '$p'."))
  }

  private def isCatalogManagedDeltaTable(tableInfo: UCTableInfo): Boolean = {
    val tableProperties = Option(tableInfo.getProperties)
    tableInfo.getTableType == TableType.MANAGED &&
    tableInfo.getDataSourceFormat == DataSourceFormat.DELTA &&
    tableProperties.exists(
      _.get(UCTableProperties.DELTA_CATALOG_MANAGED_KEY) ==
        UCTableProperties.DELTA_CATALOG_MANAGED_VALUE)
  }

  /** Prepares properties for external table creation (path credentials). */
  private def prepareExternalTableProperties(
      properties: util.Map[String, String]): util.Map[String, String] = {
    val location = properties.get(TableCatalog.PROP_LOCATION)
    assert(location != null)
    val newProps = new util.HashMap[String, String]
    newProps.putAll(properties)

    val credentialProps = UCCredentialHadoopConfs
      .builder(uri.toString, CatalogUtils.stringToURI(location).getScheme)
      .addAppVersions(ApiClientFactory.appEngineVersions())
      .tokenProvider(tokenProvider)
      .apiClient(apiClient)
      .enableCredentialRenewal(renewCredEnabled)
      .enableCredentialScopedFs(credScopedFsEnabled)
      .hadoopConf(UCSingleCatalog.sessionHadoopConf())
      .buildForPath(location, PathOperation.PATH_CREATE_TABLE)

    UCSingleCatalog.setCredentialProps(newProps, credentialProps)
    newProps
  }

  /**
   * Vends UC path credentials for a bare storage `location` and returns the resulting Hadoop
   * `fs.*` configuration entries (credential-scoped filesystem impl, initial vended credentials,
   * and the `fs.unitycatalog.*` keys that arm lazy renewal).
   *
   * This mirrors [[prepareExternalTableProperties]] but targets a path referenced directly in a
   * query (e.g. `parquet.`s3://bucket/dir``), which never flows through `loadTable`/`createTable`.
   * Used by [[ResolvePathCredentials]] to inject credentials as relation/table options so S3A can
   * access the path without a pre-registered external table. Returns an empty map for schemes the
   * credential builder does not recognize (e.g. local paths), so callers can no-op safely.
   */
  private[spark] def vendPathCredentialConf(
      spark: SparkSession,
      location: String,
      operation: PathOperation): util.Map[String, String] = {
    val (apiLocation, scheme) = UCSingleCatalog.pathForCredentialApi(location)
    if (scheme == null) return util.Collections.emptyMap[String, String]()
    UCCredentialHadoopConfs
      .builder(uri.toString, scheme)
      .addAppVersions(ApiClientFactory.appEngineVersions())
      .tokenProvider(tokenProvider)
      .apiClient(apiClient)
      .enableCredentialRenewal(renewCredEnabled)
      .enableCredentialScopedFs(credScopedFsEnabled)
      .hadoopConf(UCSingleCatalog.sessionHadoopConf(spark))
      .buildForPath(apiLocation, operation)
  }

  /**
   * Vends path credentials for a path and operation, returning an empty map when UC cannot vend
   * (path not managed, insufficient permission, etc.) so callers can fall back to ambient Hadoop
   * credentials already configured on the Spark session.
   */
  private[spark] def vendPathCredentialConfOrEmpty(
      spark: SparkSession,
      location: String,
      operation: PathOperation): util.Map[String, String] = {
    try {
      vendPathCredentialConf(spark, location, operation)
    } catch {
      case e: ApiException if UCSingleCatalog.isAmbientPathCredentialFailure(e) =>
        logDebug(
          s"Path credential vending failed for $location ($operation): ${e.getMessage}")
        util.Collections.emptyMap[String, String]()
      case e: ApiException =>
        logWarning(
          s"Path credential vending failed for $location ($operation) with HTTP ${e.getCode}: ${e.getMessage}")
        throw e
    }
  }

  /**
   * Vends path credentials when read vs write is unknown at analysis time (e.g. bare
   * `parquet.`s3://...`` in SELECT or INSERT INTO). Tries PATH_READ_WRITE first,
   * falls back to PATH_READ, then to an empty map for ambient credentials — same ambiguity
   * handling as loadTable.
   */
  private[spark] def vendPathCredentialConfWithFallback(
      spark: SparkSession,
      location: String): util.Map[String, String] = {
    val readWrite = vendPathCredentialConfOrEmpty(spark, location, PathOperation.PATH_READ_WRITE)
    if (!readWrite.isEmpty) {
      readWrite
    } else {
      logDebug(s"PATH_READ_WRITE unavailable for $location, trying PATH_READ")
      vendPathCredentialConfOrEmpty(spark, location, PathOperation.PATH_READ)
    }
  }

  override def createTable(ident: Identifier, schema: StructType, partitions: Array[Transform], properties: util.Map[String, String]): Table = {
    throw new AssertionError("deprecated `createTable` should not be called")
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table = {
    // Delta handles a rename together with other changes in one pass that does not carry
    // per-column metadata across the rename (for example `delta.typeChanges` of a widened
    // column), so a rename is accepted only on its own.
    if (changes.size > 1 && changes.exists(_.isInstanceOf[TableChange.RenameColumn])) {
      throw new UnsupportedOperationException(
        "RENAME COLUMN must be issued as its own ALTER TABLE statement, " +
          "not combined with other changes")
    }
    // Only the Delta REST API path sends a managed table's new columns to UC. On the legacy commit
    // path Delta would rename the column in the Delta log while UC keeps the old name.
    if (changes.exists(_.isInstanceOf[TableChange.RenameColumn]) &&
        !shouldUseDeltaAPIAtCommit &&
        !isDeltaOrIcebergPathTable(ident) &&
        resolveExistingTableForReplace(ident, allowMissingTable = true)
          .exists(_.getTableType == TableType.MANAGED)) {
      throw new UnsupportedOperationException(
        "RENAME COLUMN on a managed Unity Catalog table requires the Delta REST API " +
          "(deltaRestApi.enabled=true with Delta 4.3.0 or later)")
    }
    AlterTableAtomicity.validateAtomicTableChanges(
      changes.toArray, loadTable(ident).columns().map(_.name()))
    delegate.alterTable(ident, changes: _*)
  }

  override def dropTable(ident: Identifier): Boolean = delegate.dropTable(ident)

  override def invalidateTable(ident: Identifier): Unit = delegate.invalidateTable(ident)

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    delegate.renameTable(oldIdent, newIdent)

  override def listNamespaces(): Array[Array[String]] = {
    namespaceCatalog.listNamespaces()
  }

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] = {
    namespaceCatalog.listNamespaces(namespace)
  }

  override def loadNamespaceMetadata(namespace: Array[String]): util.Map[String, String] = {
    namespaceCatalog.loadNamespaceMetadata(namespace)
  }

  override def createNamespace(namespace: Array[String], metadata: util.Map[String, String]): Unit = {
    namespaceCatalog.createNamespace(namespace, metadata)
  }

  override def alterNamespace(namespace: Array[String], changes: NamespaceChange*): Unit = {
    namespaceCatalog.alterNamespace(namespace, changes: _*)
  }

  override def dropNamespace(namespace: Array[String], cascade: Boolean): Boolean = {
    namespaceCatalog.dropNamespace(namespace, cascade)
  }

  /** Only called for REPLACE TABLE and RTAS */
  override def stageReplace(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    stageReplace(
      ident,
      CatalogV2UtilWithColumnMetadata.v2ColumnsToStructType(columns),
      partitions,
      properties)
  }

  override def stageReplace(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    val stagingCatalog = requireStagingCatalog("REPLACE TABLE")
    if (isDeltaOrIcebergPathTable(ident)) {
      return stagingCatalog.stageReplace(ident, schema, partitions, properties)
    }
    // Reject a name without a schema before the Delta API hand-off. Delta reports nested names.
    if (ident.namespace().isEmpty) UCSingleCatalog.checkSingleLevelNamespace(ident)
    rejectExternalReplace("REPLACE TABLE", ident, properties)
    if (shouldDelegateReplaceToDeltaApi(properties)) {
      // Defer load + augment to the Delta-side `buildReplaceProps`. UCSingleCatalog no longer
      // loads the existing table and prepare the properties for replace as this will be done by
      // Delta instead.
      return stagingCatalog.stageReplace(ident, schema, partitions, properties)
    }
    // The following becomes dead code when Delta API is turned on
    val existingTable = resolveExistingTableForReplace(ident, allowMissingTable = false)
    val newProps = loadExistingManagedTablePropsForReplace(
      ident,
      existingTable.get,
      properties,
      "REPLACE TABLE")
    UCSingleCatalog.requireProviderSpecified("REPLACE TABLE", newProps)
    stagingCatalog.stageReplace(ident, schema, partitions, newProps)
  }

  /** Only called for CREATE OR REPLACE TABLE ... [AS SELECT] */
  override def stageCreateOrReplace(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    stageCreateOrReplace(
      ident,
      CatalogV2UtilWithColumnMetadata.v2ColumnsToStructType(columns),
      partitions,
      properties)
  }

  override def stageCreateOrReplace(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    val stagingCatalog = requireStagingCatalog("CREATE OR REPLACE TABLE")
    if (isDeltaOrIcebergPathTable(ident)) {
      return stagingCatalog.stageCreateOrReplace(ident, schema, partitions, properties)
    }
    // Reject a name without a schema before the Delta API hand-off. Delta reports nested names.
    if (ident.namespace().isEmpty) UCSingleCatalog.checkSingleLevelNamespace(ident)
    rejectExternalReplace("CREATE OR REPLACE TABLE", ident, properties)
    if (shouldDelegateReplaceToDeltaApi(properties)) {
      // Defer existence-probe + branch (create-staging vs replace) to the Delta catalog.
      // UCSingleCatalog no longer loads the existing table and prepare the properties for replace,
      // or create a staging table if table doesn't exist yet, as this will be done by Delta catalog
      // instead.
      return stagingCatalog.stageCreateOrReplace(ident, schema, partitions, properties)
    }
    // The following becomes dead code when Delta API is turned on
    val existingTable = resolveExistingTableForReplace(ident, allowMissingTable = true)
    val newProps = existingTable.map { tableInfo =>
      // Replacing existing table.
      loadExistingManagedTablePropsForReplace(
        ident,
        tableInfo,
        properties,
        "CREATE OR REPLACE TABLE")
    }.getOrElse {
      // Creating a new table -- route through the same gate as `createTable` so a fresh
      // CREATE OR REPLACE picks up the UC Delta API path when it's available.
      managedDeltaCreatePropsForDelegate(ident, properties)
    }
    UCSingleCatalog.requireProviderSpecified("CREATE OR REPLACE TABLE", newProps)
    stagingCatalog.stageCreateOrReplace(ident, schema, partitions, newProps)
  }

  /**
   * Resolves the existing UC table metadata for REPLACE / CREATE OR REPLACE.
   */
  private def resolveExistingTableForReplace(
      ident: Identifier,
      allowMissingTable: Boolean): Option[UCTableInfo] = {
    UCSingleCatalog.checkSingleLevelNamespace(ident)
    val fullTableName = UCSingleCatalog.fullTableNameForApi(name(), ident)
    try {
      Some(tablesApi.getTable(fullTableName,
        /* readStreamingTableAsManaged = */ false,
        /* readMaterializedViewAsManaged = */ false,
        /* includeBrowse = */ false))
    } catch {
      case e: ApiException if e.getCode == 404 && allowMissingTable => None
      case e: ApiException if e.getCode == 404 => throw new NoSuchTableException(ident)
    }
  }

  /**
   * True for a path-based identifier that Delta resolves itself, such as delta.`/tmp/table`.
   * Unlike [[isDeltaOrIcebergPath]], which only looks at the namespace, the name must also be an
   * absolute path, so a table in a real UC schema named delta or iceberg is not taken for one. A
   * name that is not a valid path, such as `ab:cd`, is not a path table, as in Delta's
   * isPathIdentifier.
   */
  private def isDeltaOrIcebergPathTable(ident: Identifier): Boolean =
    isDeltaOrIcebergPath(ident) && isAbsolutePath(ident.name())

  private def isAbsolutePath(name: String): Boolean =
    try new Path(name).isAbsolute
    catch { case _: IllegalArgumentException => false }

  /**
   * Only catalog-managed Delta tables can be replaced, so a replace that asks for an external table
   * fails whether or not the table exists. Creating it when it is missing would make the statement
   * work once and fail on every rerun.
   */
  private def rejectExternalReplace(
      operation: String,
      ident: Identifier,
      properties: util.Map[String, String]): Unit = {
    val clause =
      if (properties.containsKey(TableCatalog.PROP_LOCATION)) Some("LOCATION")
      else if (properties.containsKey(TableCatalog.PROP_EXTERNAL)) Some("EXTERNAL")
      else None
    clause.foreach { clause =>
      throw new ApiException(
        s"$operation with $clause is not supported for " +
          s"${UCSingleCatalog.fullTableNameForApi(name(), ident)}: external tables cannot be " +
          "replaced. Use CREATE TABLE ... LOCATION for a new table, or drop the existing one first.")
    }
  }

  private def requireStagingCatalog(operation: String): StagingTableCatalog = delegate match {
    case catalog: StagingTableCatalog => catalog
    case _ => throw new UnsupportedOperationException(s"$operation is not supported")
  }

  /** Only called for CTAS */
  override def stageCreate(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    stageCreate(
      ident,
      CatalogV2UtilWithColumnMetadata.v2ColumnsToStructType(columns),
      partitions,
      properties)
  }

  override def stageCreate(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    UCSingleCatalog.checkSingleLevelNamespace(ident)
    val stagingCatalog = requireStagingCatalog("CREATE TABLE AS SELECT (CTAS)")
    if (UCSingleCatalog.isManagedTable(properties, ident)) {
      if (hasDeltaProvider(properties)) {
        // Managed Delta table
        val newProps = managedDeltaCreatePropsForDelegate(ident, properties)
        stagingCatalog.stageCreate(ident, schema, partitions, newProps)
      } else {
        // Managed (no LOCATION, no EXTERNAL) but not Delta: UC doesn't support non-Delta managed
        // tables. Surface the same friendly error the legacy staging path used to produce.
        throw new ApiException("Unity Catalog does not support non-Delta managed table.")
      }
    } else if (properties.containsKey(TableCatalog.PROP_LOCATION)) {
      val newProps = prepareExternalTableProperties(properties)
      stagingCatalog.stageCreate(ident, schema, partitions, newProps)
    } else {
      stagingCatalog.stageCreate(ident, schema, partitions, properties)
    }
  }
}

object UCSingleCatalog extends Logging {
  // DeltaCatalog loading status for testing purpose.
  val LOAD_DELTA_CATALOG = ThreadLocal.withInitial[Boolean](() => true)
  val DELTA_CATALOG_LOADED = ThreadLocal.withInitial[Boolean](() => false)

  // True while the current thread resolves a declared write target. Thread-local because
  // DeltaCatalog does not override `loadTable(ident, writePrivileges)` and drops the argument
  // before it reaches the vend site in `UCProxy.loadV1Table`.
  private[spark] val WRITE_INTENT = ThreadLocal.withInitial[Boolean](() => false)

  private[spark] val FILE_SOURCE_FORMATS: Set[DataSourceFormat] = Set(
    DataSourceFormat.PARQUET,
    DataSourceFormat.ORC,
    DataSourceFormat.JSON,
    DataSourceFormat.CSV,
    DataSourceFormat.AVRO,
    DataSourceFormat.TEXT)

  /**
   * UC external locations and the temporary path-credentials API use canonical lowercase
   * `s3://` URLs on the server. Hadoop clients may reference the same storage as `s3a://`
   * (any casing); rewrite to `s3://` for credential lookup only and lowercase other schemes.
   */
  private[spark] def pathForCredentialApi(location: String): (String, String) = {
    val scheme = new Path(location).toUri.getScheme
    if (scheme == null) {
      (location, null)
    } else {
      val canonicalScheme =
        if (scheme.equalsIgnoreCase("s3a")) "s3" else scheme.toLowerCase
      val apiLocation = location.replaceFirst(
        s"(?i)^${java.util.regex.Pattern.quote(scheme)}://",
        s"$canonicalScheme://")
      (apiLocation, canonicalScheme)
    }
  }

  /**
   * Skip markers after an allowed vending miss so [[ResolvePathCredentials]] does not re-issue
   * RPCs on later analyzer passes. Intentionally not {@code credentials.type=path} /
   * {@code fs.unitycatalog.path}: those keys are a Hadoop {@code PathCredId} and require a
   * credential context id.
   */
  private[spark] def pathCredentialSkipProps(
      location: String): util.Map[String, String] = {
    val (apiLocation, scheme) = pathForCredentialApi(location)
    if (scheme == null) {
      util.Collections.emptyMap[String, String]()
    } else {
      val props = new util.HashMap[String, String]()
      props.put(
        UCHadoopConfConstants.UC_PATH_VENDING_ATTEMPTED_KEY,
        UCHadoopConfConstants.UC_PATH_VENDING_ATTEMPTED_VALUE)
      props.put(UCHadoopConfConstants.UC_PATH_VENDING_LOCATION_KEY, apiLocation)
      props
    }
  }

  private val errorResponseMapper = new ObjectMapper()

  /**
   * Whether a UC REST error response carries `errorCode` in its `error_code` field. UC REST
   * reports a taken name as 400, the same status as an invalid request, so only the error code
   * tells them apart.
   *
   * @param e the error from a UC REST call
   * @param errorCode the expected error code, for example `TABLE_ALREADY_EXISTS`
   * @return false when the body is missing, is not JSON or carries another error code
   */
  private[spark] def hasErrorCode(e: ApiException, errorCode: String): Boolean =
    Option(e.getResponseBody).exists { body =>
      try {
        errorResponseMapper.readTree(body).path("error_code").asText() == errorCode
      } catch {
        case parseError: JsonProcessingException =>
          logDebug("Cannot parse the UC error response; keeping the API exception", parseError)
          false
      }
    }

  /**
   * Whether a table create or rename failed because the name is taken: 400 with
   * `TABLE_ALREADY_EXISTS` from UC REST, or 409.
   *
   * @param e the error from a UC REST table create or update call
   * @return true when the error means a table or view already holds the name
   */
  private[spark] def isTableAlreadyExists(e: ApiException): Boolean =
    e.getCode == 409 || hasErrorCode(e, "TABLE_ALREADY_EXISTS")

  /**
   * Whether a UC REST call failed because its catalog or schema does not exist. Other 404s, such
   * as `TABLE_NOT_FOUND` for a missing staging table, are not.
   *
   * A missing UC catalog is reported as a missing schema too, naming both the catalog and the
   * schema. Spark's `CatalogNotFoundException` means no catalog is configured under that name,
   * which is not the case here.
   *
   * @param e the error from a UC REST call
   * @return true when the error code is `SCHEMA_NOT_FOUND` or `CATALOG_NOT_FOUND`
   */
  private[spark] def isNamespaceNotFound(e: ApiException): Boolean =
    hasErrorCode(e, "SCHEMA_NOT_FOUND") || hasErrorCode(e, "CATALOG_NOT_FOUND")

  /**
   * HTTP statuses that mean the path is not usable via UC (unmanaged / no permission) and may
   * fall back to ambient Hadoop credentials. 400 covers OSS {@code FAILED_PRECONDITION} when no
   * external location or bucket config covers the path.
   */
  private[spark] def isAmbientPathCredentialFailure(e: ApiException): Boolean = {
    val code = e.getCode
    code == 400 || code == 403 || code == 404
  }

  /**
   * Allowed miss → empty map for ambient fallback; anything else is rethrown (caller logs).
   */
  private[spark] def emptyIfAmbientPathCredentialFailure(
      e: ApiException): util.Map[String, String] = {
    if (isAmbientPathCredentialFailure(e)) {
      util.Collections.emptyMap[String, String]()
    } else {
      throw e
    }
  }

  /**
   * Returns the current session's Hadoop configuration, blended with any session-scoped
   * SQLConf overrides (this is what Spark SQL itself uses; see SPARK-23514).
   *
   * Passed to {@code UCCredentialHadoopConfs.Builder#hadoopConf} so that the builder can look up
   * any existing {@code fs.<scheme>.impl} values before overriding them with the credential-scoped
   * filesystem wrapper. Using {@code sessionState.newHadoopConf()} (instead of
   * {@code sparkContext.hadoopConfiguration}) ensures the lookup also sees Hadoop properties set
   * directly via {@code SparkSession.Builder.config("fs.<scheme>.impl", ...)} or {@code SET}
   * commands, not only those prefixed with {@code spark.hadoop.}.
   */
  def sessionHadoopConf(spark: SparkSession): Configuration =
    spark.sessionState.newHadoopConf()

  def sessionHadoopConf(): Configuration = {
    SparkSession.getActiveSession
      .map(sessionHadoopConf(_))
      .getOrElse(new Configuration())
  }

  def setCredentialProps(props: util.HashMap[String, String],
                         credentialProps: util.Map[String, String]): Unit = {
    props.putAll(credentialProps)
    // TODO: Delta requires the options to be set twice in the properties, with and without the
    //       `option.` prefix. We should revisit this in Delta.
    val prefix = TableCatalog.OPTION_PREFIX
    props.putAll(credentialProps.map {
      case (k, v) => (prefix + k, v)
    }.asJava)
  }

  def requireProviderSpecified(
      operation: String,
      properties: util.Map[String, String]): Unit = {
    Preconditions.checkArgument(
      properties.get(TableCatalog.PROP_PROVIDER) != null,
      "%s requires USING <format> (for example, USING DELTA)",
      operation)
  }

  /**
   * Determines whether a table should be created as a managed table.
   *
   * A table is considered managed if it has no EXTERNAL clause, no LOCATION clause,
   * and is not a path-based table (e.g., parquet.`/file/path`).
   *
   * @param properties the table properties from the CREATE TABLE command
   * @param ident the table identifier
   * @return true if the table should be managed, false otherwise
   */
  private def isManagedTable(properties: util.Map[String, String], ident: Identifier): Boolean = {
    val hasExternalClause = properties.containsKey(TableCatalog.PROP_EXTERNAL)
    val hasLocationClause = properties.containsKey(TableCatalog.PROP_LOCATION)
    val isPathTable = ident.namespace().length == 1 && new Path(ident.name()).isAbsolute
    !hasExternalClause && !hasLocationClause && !isPathTable
  }

  /**
   * Rejects a nested namespace. An empty namespace passes.
   *
   * @param namespace the namespace Spark passed to the catalog
   * @throws ApiException if the namespace is nested
   */
  def checkUnsupportedNestedNamespace(namespace: Array[String]): Unit = {
    if (namespace.length > 1) {
      throw new ApiException("Nested namespaces are not supported: " + namespace.mkString("."))
    }
  }

  /**
   * Rejects a namespace that is not exactly one schema name.
   *
   * @param namespace the namespace Spark passed to the catalog
   * @throws ApiException if the namespace is empty or nested
   */
  def checkSingleLevelNamespace(namespace: Array[String]): Unit = {
    if (namespace.isEmpty) {
      throw new ApiException(
        "Empty namespaces are not supported: name a schema, as in catalog.schema")
    }
    checkUnsupportedNestedNamespace(namespace)
  }

  /**
   * Rejects an identifier whose namespace is not exactly one schema name.
   *
   * @param ident the table or view identifier Spark passed to the catalog
   * @throws ApiException if the identifier's namespace is empty or nested
   */
  def checkSingleLevelNamespace(ident: Identifier): Unit = {
    if (ident.namespace().isEmpty) {
      throw new ApiException(
        s"Empty namespaces are not supported: name a schema for ${ident.name()}, as in " +
          s"catalog.schema.${ident.name()}")
    }
    checkSingleLevelNamespace(ident.namespace())
  }

  /**
   * Constructs a fully qualified table name for Unity Catalog API calls.
   *
   * This method creates a three-part name in the format `catalog.schema.table` by combining
   * the catalog name with the schema name (from the identifier's namespace) and table name.
   * It is NOT backtick quoted like what is usually used in SQL statements even if the names have
   * special characters like hyphens.
   *
   * Example:
   * catalogName=catalog, ident=(schema, table): it returns "catalog.schema.table"
   * catalogName=cata-log, ident=(sche-ma, ta-ble): it returns "cata-log.sche-ma.ta-ble" (no quote)
   * catalogName=catalog, ident=((schema1, schema2), table): it throws
   *   ApiException(Nested namespace not supported)
   *
   * @param catalogName the name of the catalog
   * @param ident the table identifier containing the namespace (schema) and table name
   * @return a fully qualified table name in the format "catalog.schema.table"
   * @throws ApiException if the identifier's namespace is empty or nested
   */
  def fullTableNameForApi(catalogName: String, ident: Identifier): String = {
    checkSingleLevelNamespace(ident)
    Seq(catalogName, ident.namespace()(0), ident.name()).mkString(".")
  }

  /**
   * True when `ident` can be expressed as the dotted `catalog.schema.table` string UC identifies
   * tables by. Cloud paths (including extensionless ones like `s3://bucket/dir/part`) carry `/`
   * in the table name and can never denote a UC table row.
   *
   * Spark asks the current catalog to load every relation before falling back to path-based
   * resolution, so `SELECT * FROM parquet.`s3://bucket/dir/part`` arrives here as schema
   * `parquet` with the path as the table name. Callers treat these as absent, which lets Spark
   * carry on to `ResolveSQLOnFile` -- see [[UCProxy.getUCTableLike]].
   */
  def isAddressableTableName(ident: Identifier): Boolean = {
    ident.namespace().length == 1 &&
      !ident.namespace()(0).contains("/") &&
      !ident.name().contains("/")
  }

  /**
   * Rejects a rename target outside the source's schema, which UC `updateTable` cannot move a table
   * to. Spark hands the RENAME TO target over as written, without stripping a leading catalog name,
   * so `table`, `schema.table` and `<catalogName>.schema.table` are all accepted when they name the
   * source's schema.
   */
  private[spark] def requireSameSchemaRenameTarget(
      catalogName: String,
      oldIdent: Identifier,
      newIdent: Identifier): Unit = {
    checkSingleLevelNamespace(oldIdent)
    val schema = oldIdent.namespace().head
    val isSameSchema = newIdent.namespace() match {
      case Array() => true
      case Array(ns) => ns == schema
      case Array(catalog, ns) => catalog == catalogName && ns == schema
      case _ => false
    }
    if (!isSameSchema) {
      throw new UnsupportedOperationException(
        s"Renaming into another catalog or schema is not supported: " +
          s"${oldIdent.namespace().mkString(".")} to ${newIdent.namespace().mkString(".")}")
    }
  }

}

/** Internal signal that preserves a view row rejected by the table-only catalog surface. */
private[spark] final class ViewFoundDuringTableLoadException(
    ident: Identifier,
    val tableInfo: UCTableInfo)
  extends NoSuchTableException(ident)

// An internal proxy to talk to the UC client.
private[spark] class UCProxy(
    uri: URI,
    tokenProvider: TokenProvider,
    renewCredEnabled: Boolean,
    credScopedFsEnabled: Boolean,
    serverSidePlanningEnabled: Boolean,
    apiClient: ApiClient,
    protected[spark] val tablesApi: TablesApi)
  extends TableCatalog
  with UCProxyViewSupport
  with SupportsNamespaces
  with Logging {
  private[this] var name: String = null
  private[this] var schemasApi: SchemasApi = null

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    this.name = name
    schemasApi = new SchemasApi(apiClient)
  }

  override def name(): String = {
    assert(this.name != null)
    this.name
  }

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    // Which view-like rows to hide from the table surface is version-specific: on Spark 4.2 all
    // view-like types are served via listViews, while on 4.0/4.1 plain views remain here so they
    // stay readable without a v2 view catalog.
    listUCTableLikes(namespace)
      .filterNot(t => hideFromTableListing(t.getTableType))
      .map(table => Identifier.of(namespace, table.getName))
      .toArray
  }

  private[spark] def listUCTableLikes(namespace: Array[String]): Seq[UCTableInfo] = {
    val catalogName = this.name
    val schemaName = namespace.head
    val tables = ArrayBuffer.empty[UCTableInfo]
    var pageToken: String = null
    do {
      val response = try {
        tablesApi.listTables(
          catalogName, schemaName, /* limit */ 0, pageToken, /* includeBrowse = */ false)
      } catch {
        case e: ApiException if UCSingleCatalog.isNamespaceNotFound(e) =>
          throw new NoSuchNamespaceException(Array(catalogName, schemaName))
      }
      tables ++= response.getTables.asScala
      pageToken = response.getNextPageToken
    } while (pageToken != null && pageToken.nonEmpty)
    tables.toSeq
  }

  // Returns `None` on a 404 so callers can branch on presence/absence without catching an
  // exception. `loadTable` re-raises `NoSuchTableException` on `None` (Spark's resolver expects
  // that); the passive-filter paths (`dropTable`, `dropView`) and `loadView` map `None` to their
  // own not-found result.
  //
  // Names UC cannot address answer `None` without an RPC. UC rejects them with 400, which Spark's
  // resolver does not absorb the way it absorbs a not-found, so asking would surface a name Spark
  // is merely probing (a bare `parquet.`s3://...`` path) as a query failure.
  private[spark] def getUCTableLike(ident: Identifier): Option[UCTableInfo] = {
    if (!UCSingleCatalog.isAddressableTableName(ident)) return None
    val fullName = UCSingleCatalog.fullTableNameForApi(this.name, ident)
    try {
      Some(tablesApi.getTable(
        fullName,
        /* readStreamingTableAsManaged = */ true,
        /* readMaterializedViewAsManaged = */ true,
        /* includeBrowse = */ false))
    } catch {
      case e: ApiException if e.getCode == 404 => None
    }
  }

  private def readCredentialsOrServerSidePlanning(
      credBuilder: UCCredentialHadoopConfs.Builder,
      tableId: String,
      identifier: TableIdentifier): util.Map[String, String] = {
    try {
      credBuilder.buildForTable(tableId, TableOperation.READ)
    } catch {
      case e: ApiException =>
        logWarning(s"READ credential generation failed for table $identifier: ${e.getMessage}")
        if (serverSidePlanningEnabled) {
          enableServerSidePlanningConfig(identifier)
          Map.empty[String, String].asJava
        } else {
          throw e
        }
    }
  }

  // Single-RPC table path. Calls UC `getTable` once and routes view-like rows through a
  // version-specific hook (rejected from the table surface on 4.2; plain views resolved as
  // read-only V1 views on 4.0/4.1).
  override def loadTable(ident: Identifier): Table = {
    val t = getUCTableLike(ident).getOrElse(throw new NoSuchTableException(ident))
    if (UCViewTypes.isViewLikeTableType(t.getTableType)) {
      loadViewLikeFromTableSurface(t, ident)
    } else {
      loadV1Table(t)
    }
  }

  private[spark] def loadV1Table(t: UCTableInfo): Table = {
    val identifier = TableIdentifier(t.getName, Some(t.getSchemaName), Some(t.getCatalogName))
    val columns = t.getColumns.asScala.toSeq
    val (partitionCols, dataCols) = columns.partition(_.getPartitionIndex != null)
    val sortedPartitionCols = partitionCols.sortBy(_.getPartitionIndex.intValue)
    // Spark's file sources read and write a table as its data columns followed by its partition
    // columns, the order Spark's own catalog stores. Other formats keep the declared order.
    val isFileSource = UCSingleCatalog.FILE_SOURCE_FORMATS.contains(t.getDataSourceFormat)
    val fields = (if (isFileSource) {
      dataCols ++ sortedPartitionCols
    } else {
      columns
    }).map(toStructField).toArray
    val locationUri = CatalogUtils.stringToURI(t.getStorageLocation)
    val tableId = t.getTableId

    val credBuilder =
      UCCredentialHadoopConfs
        .builder(uri.toString, locationUri.getScheme)
        .addAppVersions(ApiClientFactory.appEngineVersions())
        .tokenProvider(tokenProvider)
        .apiClient(apiClient)
        .enableCredentialRenewal(renewCredEnabled)
        .enableCredentialScopedFs(credScopedFsEnabled)
        .hadoopConf(UCSingleCatalog.sessionHadoopConf())

    // Intent-less loads still request READ_WRITE first: write paths such as Delta's OPTIMIZE,
    // ALTER TABLE and streaming sinks resolve their target through the intent-less overload.
    val extraSerdeProps = try {
      credBuilder.buildForTable(tableId, TableOperation.READ_WRITE)
    } catch {
      case e: ApiException =>
        if (UCSingleCatalog.WRITE_INTENT.get()) {
          // Fail fast: READ credentials would only defer the denial to the storage layer mid-job.
          throw e
        }
        logWarning(
          s"READ_WRITE credential generation failed for table $identifier: ${e.getMessage}")
        readCredentialsOrServerSidePlanning(credBuilder, tableId, identifier)
    }

    // For unrecognized schemes (e.g. file://) the credential switch returns empty without props;
    // treat that the same as a failed fetch so SSP-enabled tables on unsupported schemes still work.
    if (extraSerdeProps.isEmpty && serverSidePlanningEnabled) {
      enableServerSidePlanningConfig(identifier)
    }

    val isDelta = t.getDataSourceFormat == DataSourceFormat.DELTA
    // Delta tables keep all UC properties as storage properties, unchanged (Delta reads
    // UC_TABLE_ID_KEY there), and take their comment and table properties from the Delta log.
    // Other formats split them like Spark's session catalog: OPTIONS become reader and writer
    // options, and the rest, minus Spark's bare duplicate of each option, are table properties.
    val (tableProperties, dataSourceOptions) = if (isDelta) {
      (Map.empty[String, String], t.getProperties.asScala.toMap)
    } else {
      (UCTableProperties.tablePropertiesWithoutOptions(t.getProperties).asScala.toMap,
        UCTableProperties.dataSourceOptions(t.getProperties).asScala.toMap)
    }
    val storageProperties = (dataSourceOptions ++ extraSerdeProps).asJava
    val sparkTable = CatalogTable(
      identifier,
      tableType = if (t.getTableType == TableType.MANAGED) {
        CatalogTableType.MANAGED
      } else {
        CatalogTableType.EXTERNAL
      },
      storage = SparkCatalogCompatibility.catalogStorageFormatWithLocation(
        locationUri, storageProperties),
      schema = StructType(fields),
      provider = Some(t.getDataSourceFormat.getValue.toLowerCase()),
      properties = tableProperties,
      comment = if (isDelta) None else Option(t.getComment),
      createTime = t.getCreatedAt,
      tracksPartitionsInCatalog = false,
      partitionColumnNames = sortedPartitionCols.map(_.getName)
    )
    // Spark separates table lookup and data source resolution. To support Spark native data
    // sources, here we return the `V1Table` which only contains the table metadata. Spark will
    // resolve the data source and create scan node later. File sources read CHAR and VARCHAR as
    // STRING and need the catalog table to hold them that way, as Spark's session catalog does.
    // Other formats keep the declared types.
    if (isFileSource) V1TableWithCharVarchar(sparkTable) else asV1Table(sparkTable)
  }

  private[spark] def toStructField(col: ColumnInfo): StructField =
    StructField(
      col.getName,
      // Prefer Spark's DDL parser, falling back to type_json when Delta stores a type string that
      // fromDDL rejects (such as geometry(OGC:CRS84)) but fromJson reads.
      try {
        DataType.fromDDL(col.getTypeText)
      } catch {
        case ddlError: ParseException if col.getTypeJson != null =>
          try {
            UCColumnConversions.stripDeltaColumnMappingMetadata(
              DataType.fromJson(s"""{"type":"struct","fields":[${col.getTypeJson}]}""")
                .asInstanceOf[StructType]
                .fields
                .head
                .dataType)
          } catch {
            case NonFatal(jsonError) =>
              ddlError.addSuppressed(jsonError)
              throw ddlError
          }
      },
      col.getNullable,
      UCColumnConversions.metadataOf(col.getName, col.getTypeJson))
      .withComment(col.getComment)

  private[spark] def asV1Table(catalogTable: CatalogTable): Table = {
    Class.forName("org.apache.spark.sql.connector.catalog.V1Table")
      .getDeclaredConstructor(classOf[CatalogTable])
      .newInstance(catalogTable)
      .asInstanceOf[Table]
  }

  /**
   * Spark 4.2's `TableCatalog` made `createTable(ident, TableInfo)` the canonical entry
   * point; this legacy 4-arg method carries all the create-table logic.
   */
  override def createTable(ident: Identifier, schema: StructType, partitions: Array[Transform], properties: util.Map[String, String]): Table = {
    UCSingleCatalog.checkSingleLevelNamespace(ident)
    UCSingleCatalog.requireProviderSpecified("CREATE TABLE", properties)

    val createTable = new CreateTable()
    createTable.setName(ident.name())
    createTable.setSchemaName(ident.namespace().head)
    createTable.setCatalogName(this.name)

    val hasExternalClause = properties.containsKey(TableCatalog.PROP_EXTERNAL)
    val storageLocation = properties.get(TableCatalog.PROP_LOCATION)
    assert(storageLocation != null, "location should either be user specified or system generated.")
    val isManagedLocation = Option(properties.get(TableCatalog.PROP_IS_MANAGED_LOCATION))
      .exists(_.equalsIgnoreCase("true"))
    val format = properties.get("provider")
    if (isManagedLocation) {
      assert(!hasExternalClause, "location is only generated for managed tables.")
      if (!format.equalsIgnoreCase(DataSourceFormat.DELTA.name)) {
        throw new ApiException("Unity Catalog does not support non-Delta managed table.")
      }
      createTable.setTableType(TableType.MANAGED)
    } else {
      createTable.setTableType(TableType.EXTERNAL)
    }
    createTable.setStorageLocation(storageLocation)

    val partitionColNames: Seq[String] =
      UCColumnConversions.partitionColumnNames(partitions).asScala.toSeq
    val columns: Seq[ColumnInfo] = schema.fields.toSeq.zipWithIndex.map { case (field, i) =>
      val column = new ColumnInfo()
      column.setName(field.name)
      if (field.getComment().isDefined) {
        column.setComment(field.getComment.get)
      }
      column.setNullable(field.nullable)
      column.setTypeText(field.dataType.catalogString)
      column.setTypeName(convertDataTypeToTypeName(field.dataType))
      column.setTypeJson(UCColumnConversions.toStructFieldJson(field))
      column.setPosition(i)
      val partitionIdx = partitionColNames.indexWhere(_.equalsIgnoreCase(field.name))
      if (partitionIdx >= 0) column.setPartitionIndex(partitionIdx)
      column
    }
    val dataSourceFormat = convertDatasourceFormat(format)
    // Spark also passes each OPTIONS entry without the `option.` prefix, so OPTIONS (comment '#')
    // arrives as the table comment unless a COMMENT clause replaced it. Non-Delta tables drop that
    // bare copy here, as they do on load. Spark passes the same properties for an explicit COMMENT
    // with the same value, so that description is also dropped.
    val comment = Option(properties.get(TableCatalog.PROP_COMMENT)).filterNot { _ =>
      dataSourceFormat != DataSourceFormat.DELTA &&
        UCTableProperties.isBareCopyOfOption(properties, TableCatalog.PROP_COMMENT)
    }
    comment.foreach(createTable.setComment(_))
    createTable.setColumns(columns)
    createTable.setDataSourceFormat(dataSourceFormat)
    // Drop V2 reserved keys, vended fs.* credentials, and Spark Hive-metastore schema JSON.
    // Same deny-list as createView; see UCTableProperties.shouldPersistProperty.
    val propertiesToServer = properties.view
      .filterKeys(UCTableProperties.shouldPersistProperty(_))
      .toMap
    createTable.setProperties(propertiesToServer)
    try {
      tablesApi.createTable(createTable)
    } catch {
      // Spark ignores only TableAlreadyExistsException for CREATE TABLE IF NOT EXISTS, and
      // RelationCatalog requires it when a view (or a table created concurrently) holds `ident`.
      case e: ApiException if UCSingleCatalog.isTableAlreadyExists(e) =>
        throw new TableAlreadyExistsException(ident)
      case e: ApiException if UCSingleCatalog.isNamespaceNotFound(e) =>
        throw new NoSuchNamespaceException(Array(this.name, ident.namespace().head))
    }
    invalidateTable(ident)
    loadTable(ident)
  }


  private def convertDatasourceFormat(format: String): DataSourceFormat = {
    format.toUpperCase match {
      case "PARQUET" => DataSourceFormat.PARQUET
      case "CSV" => DataSourceFormat.CSV
      case "DELTA" => DataSourceFormat.DELTA
      case "JSON" => DataSourceFormat.JSON
      case "ORC" => DataSourceFormat.ORC
      case "TEXT" => DataSourceFormat.TEXT
      case "AVRO" => DataSourceFormat.AVRO
      case _ => throw new ApiException("DataSourceFormat not supported: " + format)
    }
  }

  private[spark] def convertDataTypeToTypeName(dataType: DataType): ColumnTypeName = {
    dataType match {
      case _: BooleanType => ColumnTypeName.BOOLEAN
      case _: ByteType => ColumnTypeName.BYTE
      case _: ShortType => ColumnTypeName.SHORT
      case _: IntegerType => ColumnTypeName.INT
      case _: LongType => ColumnTypeName.LONG
      case _: FloatType => ColumnTypeName.FLOAT
      case _: DoubleType => ColumnTypeName.DOUBLE
      case _: DateType => ColumnTypeName.DATE
      case _: TimestampType => ColumnTypeName.TIMESTAMP
      case _: TimestampNTZType => ColumnTypeName.TIMESTAMP_NTZ
      case _: CharType => ColumnTypeName.CHAR
      case _: StringType | _: VarcharType => ColumnTypeName.STRING
      case _: BinaryType => ColumnTypeName.BINARY
      case _: DecimalType => ColumnTypeName.DECIMAL
      case _: DayTimeIntervalType | _: YearMonthIntervalType =>
        ColumnTypeName.INTERVAL
      case _: ArrayType => ColumnTypeName.ARRAY
      case _: StructType => ColumnTypeName.STRUCT
      case _: MapType => ColumnTypeName.MAP
      case _: NullType => ColumnTypeName.NULL
      case _: UserDefinedType[_] => ColumnTypeName.USER_DEFINED_TYPE
      case _: VariantType => ColumnTypeName.VARIANT
      case _ => GeoTypes.typeName(dataType).getOrElse(ColumnTypeName.UNKNOWN_DEFAULT_OPEN_API)
    }
  }

  /**
   * Enables server-side planning by setting the appropriate Spark config.
   * Called when credential vending fails but SSP is enabled, allowing Delta
   * to use server-side planning for data access instead of credentials from UC.
   */
  private def enableServerSidePlanningConfig(identifier: TableIdentifier): Unit = {
    SparkSession.getActiveSession match {
      case Some(spark) =>
        spark.conf.set("spark.databricks.delta.catalog.enableServerSidePlanning", "true")
        logInfo(
          s"Server-side planning enabled for table $identifier. " +
          s"Set spark.databricks.delta.catalog.enableServerSidePlanning=true. " +
          s"Proceeding with empty credentials. Delta will use server-side planning for data access."
        )
      case None =>
        logWarning(
          s"Server-side planning enabled for table $identifier but no active SparkSession found. " +
          s"Cannot set Spark config. Table access may fail."
        )
    }
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table = {
    throw new UnsupportedOperationException("Altering a table is not supported yet")
  }

  override def dropTable(ident: Identifier): Boolean = {
    // Spark's `DROP TABLE` always lands in `TableCatalog.dropTable`, regardless of what kind
    // of object actually sits at `ident`. We resolve the kind via UC `getTable` first so a
    // view-like row never reaches `tablesApi.deleteTable`; the version-specific hook decides
    // whether such a row is passively filtered (returns false) or rejected.
    val t = getUCTableLike(ident) match {
      case Some(t) => t
      case None => return false
    }
    if (UCViewTypes.isViewLikeTableType(t.getTableType)) {
      return dropViewLikeFromTableSurface(t)
    }
    // `deleteTable` returns the (empty) response body, not an HTTP status; a real failure throws
    // ApiException. Issue the delete for its side effect and report success.
    tablesApi.deleteTable(UCSingleCatalog.fullTableNameForApi(this.name, ident))
    invalidateTable(ident)
    true
  }

  /**
   * Drops the relation Spark caches for a table this catalog loads as a [[V1Table]], so the next
   * read uses the table's current location. Spark caches that relation under the table's name and,
   * unlike for its built-in session catalog, never drops it when a catalog plugin drops, creates,
   * renames or refreshes the table. Only the active session's entry is dropped: another session
   * that read the table keeps reading its old location until it refreshes the table. Clears the
   * name as given and, when different, its lowercased form.
   */
  override def invalidateTable(ident: Identifier): Unit = {
    if (UCSingleCatalog.isAddressableTableName(ident)) {
      SparkSession.getActiveSession match {
        case Some(spark) =>
          // Spark keys the relation by the identifier `loadV1Table` builds from the names the
          // server returns: as written here, or lowercased if the server stores them that way.
          val catalog = name()
          val schema = ident.namespace().head
          val table = ident.name()
          val exact = QualifiedTableName(catalog, schema, table)
          val lower = QualifiedTableName(
            catalog.toLowerCase(Locale.ROOT),
            schema.toLowerCase(Locale.ROOT),
            table.toLowerCase(Locale.ROOT))
          Seq(exact, lower).distinct.foreach(spark.sessionState.catalog.invalidateCachedTable)
        case None =>
          logWarning(
            s"No active SparkSession, so the cached relation of table $ident was not invalidated.")
      }
    }
  }

  /**
   * Renames a table of any type or format within its schema through UC REST `updateTable` with
   * `new_name`. The rename only changes the name in UC: the table ID and storage location stay the
   * same. Drops the active session's cached relations of both names, as [[invalidateTable]] does.
   */
  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit = {
    renameInSchema(
      oldIdent,
      newIdent,
      new NoSuchTableException(oldIdent),
      new TableAlreadyExistsException(_))
    // SQL ALTER TABLE invalidates the source itself, but a direct catalog call does not.
    invalidateTable(oldIdent)
    // The session may have read another table under the new name before it was dropped elsewhere.
    // The target may be written as `table`, `schema.table` or `catalog.schema.table`, so take the
    // schema from the source.
    invalidateTable(Identifier.of(oldIdent.namespace(), newIdent.name()))
  }

  /**
   * Renames a table or view within its schema through UC REST `updateTable` with `new_name`.
   *
   * @param notFound thrown when the source does not exist
   * @param alreadyExists builds the exception thrown when the target name is taken
   */
  private[spark] def renameInSchema(
      oldIdent: Identifier,
      newIdent: Identifier,
      notFound: => Throwable,
      alreadyExists: Identifier => Throwable): Unit = {
    UCSingleCatalog.requireSameSchemaRenameTarget(this.name, oldIdent, newIdent)
    // Path-style names are not UC tables: answer not-found without an RPC, as getUCTableLike does.
    if (!UCSingleCatalog.isAddressableTableName(oldIdent)) throw notFound
    try {
      tablesApi.updateTable(
        UCSingleCatalog.fullTableNameForApi(this.name, oldIdent),
        new UpdateTable().newName(newIdent.name()))
    } catch {
      case e: ApiException if e.getCode == 404 => throw withServerError(notFound, e)
      case e: ApiException if UCSingleCatalog.isTableAlreadyExists(e) =>
        throw withServerError(
          alreadyExists(Identifier.of(oldIdent.namespace(), newIdent.name())),
          e)
      // A server from before `updateTable` supported `new_name` answers 501 UNIMPLEMENTED.
      case e: ApiException if e.getCode == 501 =>
        throw new UnsupportedOperationException(
          "Renaming is not supported by this Unity Catalog server", e)
    }
  }

  /**
   * Attaches the server's error, which says whether a 404 was the table, schema or catalog. Spark's
   * view exceptions take no cause and refuse `initCause`, so it is attached as suppressed.
   */
  private def withServerError(error: Throwable, serverError: ApiException): Throwable = {
    error.addSuppressed(serverError)
    error
  }

  override def listNamespaces(): Array[Array[String]] = {
    val schemas = ArrayBuffer.empty[Array[String]]
    var pageToken: String = null
    do {
      val response = schemasApi.listSchemas(
        name, /* limit */ 0, pageToken, /* includeBrowse = */ false)
      schemas ++= response.getSchemas.asScala.map(schema => Array(schema.getName))
      pageToken = response.getNextPageToken
    } while (pageToken != null && pageToken.nonEmpty)
    schemas.toArray
  }

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] = {
    throw new UnsupportedOperationException("Multi-layer namespace is not supported in Unity Catalog")
  }

  override def loadNamespaceMetadata(namespace: Array[String]): util.Map[String, String] = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    val schema = try {
      schemasApi.getSchema(name + "." + namespace(0), /* includeBrowse = */ false)
    } catch {
      case e: ApiException if e.getCode == 404 =>
        throw new NoSuchNamespaceException(namespace)
    }
    // flatten the schema properties to a map, with the key prefixed by "properties:"
    val metadata = schema.getProperties.asScala.map {
      case (k, v) =>  SchemaInfo.JSON_PROPERTY_PROPERTIES + ":" + k -> v
    }
    metadata(SchemaInfo.JSON_PROPERTY_NAME) = schema.getName
    metadata(SchemaInfo.JSON_PROPERTY_CATALOG_NAME) = schema.getCatalogName
    metadata(SchemaInfo.JSON_PROPERTY_COMMENT) = schema.getComment
    metadata(SchemaInfo.JSON_PROPERTY_FULL_NAME) = schema.getFullName
    metadata(SchemaInfo.JSON_PROPERTY_CREATED_AT) = if (schema.getCreatedAt != null) {schema.getCreatedAt.toString} else {"null"}
    metadata(SchemaInfo.JSON_PROPERTY_UPDATED_AT) = if (schema.getUpdatedAt != null) {schema.getUpdatedAt.toString} else {"null"}
    metadata(SchemaInfo.JSON_PROPERTY_SCHEMA_ID) = schema.getSchemaId
    Option(schema.getStorageRoot).foreach(metadata(SupportsNamespaces.PROP_LOCATION) = _)
    metadata.asJava
  }

  override def createNamespace(namespace: Array[String], metadata: util.Map[String, String]): Unit = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    val createSchema = new CreateSchema()
    createSchema.setCatalogName(this.name)
    createSchema.setName(namespace.head)
    // COMMENT and LOCATION are schema fields in UC, not properties
    val properties = new util.HashMap[String, String](metadata)
    Option(properties.remove(SupportsNamespaces.PROP_COMMENT)).foreach(createSchema.setComment)
    Option(properties.remove(SupportsNamespaces.PROP_LOCATION)).foreach(createSchema.setStorageRoot)
    createSchema.setProperties(properties)
    // Spark 4.2 removed the namespaceExists() pre-check from CreateNamespaceExec. It relies on the
    // catalog throwing NamespaceAlreadyExistsException for IF NOT EXISTS handling. On Spark 4.0/4.1
    // the pre-check prevents this path.
    try {
      schemasApi.createSchema(createSchema)
    } catch {
      case e: ApiException if (e.getCode == 400 || e.getCode == 409) &&
        e.getResponseBody != null &&
        e.getResponseBody.contains("SCHEMA_ALREADY_EXISTS") =>
        throw new NamespaceAlreadyExistsException(namespace)
    }
  }

  override def alterNamespace(namespace: Array[String], changes: NamespaceChange*): Unit = {
    throw new UnsupportedOperationException("Renaming a namespace is not supported yet")
  }

  override def dropNamespace(namespace: Array[String], cascade: Boolean): Boolean = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    schemasApi.deleteSchema(name + "." + namespace.head, cascade)
    true
  }
}
