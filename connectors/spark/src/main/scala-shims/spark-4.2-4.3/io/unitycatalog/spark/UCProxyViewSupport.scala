package io.unitycatalog.spark

import java.util

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import io.unitycatalog.client.ApiException
import io.unitycatalog.client.model.{
  ColumnInfo,
  ColumnTypeName,
  CreateTable,
  Dependency => UCDependency,
  DependencyList => UCDependencyList,
  TableDependency => UCTableDependency,
  TableInfo => UCTableInfo,
  TableType,
  UpdateTable
}
import io.unitycatalog.client.api.TablesApi
import org.apache.spark.sql.catalyst.analysis.{
  NoSuchNamespaceException,
  NoSuchTableException,
  NoSuchViewException,
  SchemaCompensation,
  SchemaUnsupported,
  ViewAlreadyExistsException
}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{
  Column,
  Dependency,
  DependencyList,
  Identifier,
  Relation,
  RelationCatalog,
  Table,
  TableCatalog,
  TableDependency,
  TableSummary,
  View
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/**
 * Spark-4.2-only mixin providing the relation and view overrides that
 * [[org.apache.spark.sql.connector.catalog.RelationCatalog]] adds to `UCProxy`. Mixed
 * into `UCProxy` and resolved per Spark version via the `scala-shims/spark-X.Y/`
 * directory mechanism.
 *
 * Self-typed against [[UCProxy]] so it can read the proxy's `tablesApi`, `name()`, and
 * helper methods.
 */
trait UCProxyViewSupport extends RelationCatalog { self: UCProxy =>

  override def listViews(namespace: Array[String]): Array[Identifier] = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    listUCTableLikes(namespace)
      .filter(t => UCViewTypes.isViewLikeTableType(t.getTableType))
      .map(table => Identifier.of(namespace, table.getName))
      .toArray
  }

  /**
   * Metadata-only table summaries, without view-like rows.
   *
   * The default `TableCatalog.listTableSummaries` calls `loadTable` on every table just to read its
   * type, and `UCProxy.loadTable` -> `loadV1Table` unconditionally vends storage credentials -- so
   * a single non-externalizable (e.g. `TABLE_STANDARD`/managed) table would fail the whole listing
   * with a 400 `EXTERNAL_ACCESS_NOT_ALLOWED_FOR_TABLE`.
   *
   * Override it to build each `TableSummary` straight from the single `listTables` RPC row (the
   * same rows `listTables` already reads for filtering), using the row's `getTableType()` and no
   * `loadTable` -- so listing never vends credentials. View-like rows are excluded here
   * (`listViews` and `listRelationSummaries` return them), exactly mirroring `UCProxy.listTables`.
   * Loading such a table for a real read (e.g. `SELECT`) still correctly fails, since that
   * genuinely needs credentials.
   */
  override def listTableSummaries(namespace: Array[String]): Array[TableSummary] = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    listUCTableLikes(namespace)
      .filterNot(t => UCViewTypes.isViewLikeTableType(t.getTableType))
      .map(tableSummary(namespace, _))
      .toArray
  }

  /**
   * Tables, then views, for `SHOW TABLES`. Same result as Spark's default, which calls
   * [[listTableSummaries]] and [[listViews]] and so would list the whole schema twice. Built only
   * from the `listTables` rows, so it never loads a table or vends credentials. Every view-like row
   * is a `VIEW_TABLE_TYPE`.
   */
  override def listRelationSummaries(namespace: Array[String]): Array[TableSummary] = {
    UCSingleCatalog.checkSingleLevelNamespace(namespace)
    val (views, tables) = listUCTableLikes(namespace)
      .partition(t => UCViewTypes.isViewLikeTableType(t.getTableType))
    val viewSummaries = views.map { view =>
      TableSummary.of(Identifier.of(namespace, view.getName), TableSummary.VIEW_TABLE_TYPE)
    }
    (tables.map(tableSummary(namespace, _)) ++ viewSummaries).toArray
  }

  private def tableSummary(namespace: Array[String], table: UCTableInfo): TableSummary =
    TableSummary.of(
      Identifier.of(namespace, table.getName),
      UCViewTypes.ucTableTypeToSparkTableSummaryType(table.getTableType))

  // View-like rows are served through the RelationCatalog/ViewCatalog surface, so reject them from
  // the table surface. Carry the fetched row in the exception so `UCSingleCatalog.loadRelation`'s
  // fallback can build the view without a second `getTable`.
  protected[spark] def loadViewLikeFromTableSurface(t: UCTableInfo, ident: Identifier): Table =
    throw new ViewFoundDuringTableLoadException(ident, t)

  protected[spark] def hideFromTableListing(tableType: TableType): Boolean =
    UCViewTypes.isViewLikeTableType(tableType)

  // `RelationCatalog` puts tables and views in a shared identifier namespace, and its spec requires
  // `dropTable` to passive-filter view-like rows: a `DROP TABLE <view>` must look like "nothing
  // here" and return false rather than delete the view. (`dropView` is symmetric: returns false
  // for a table.)
  protected[spark] def dropViewLikeFromTableSurface(t: UCTableInfo): Boolean =
    false

  override def loadRelation(ident: Identifier): Relation = {
    val t = getUCTableLike(ident).getOrElse(throw new NoSuchTableException(ident))
    if (UCViewTypes.isViewLikeTableType(t.getTableType)) {
      if (UCViewTypes.isViewCommandsSupportedTableType(t.getTableType)) {
        toView(t)
      } else {
        throw new NoSuchTableException(ident)
      }
    } else {
      loadV1Table(t)
    }
  }

  override def loadView(ident: Identifier): View = {
    val t = getUCTableLike(ident).getOrElse(throw new NoSuchViewException(ident))
    if (!UCViewTypes.isViewLikeTableType(t.getTableType)) {
      throw new NoSuchViewException(ident)
    }
    if (!UCViewTypes.isViewCommandsSupportedTableType(t.getTableType)) {
      // A listed-but-unmapped view kind (e.g. MATERIALIZED_VIEW, `None` in `viewLikeUcTypes`):
      // it DOES appear in `listViews`, so reporting `NoSuchViewException` here would be
      // confusing ("SHOW VIEWS lists it, DESCRIBE says it's missing"). Report that the kind is
      // not loadable yet instead. (`loadRelation` on the table-resolution path still throws
      // `NoSuchTableException` because Spark's table resolver only understands that.)
      throw new UnsupportedOperationException(
        s"Loading a ${t.getTableType} view is not supported yet")
    }
    toView(t)
  }

  override def createView(ident: Identifier, view: View): View = {
    val ct = buildCreateViewRequest(ident, view)
    try {
      tablesApi.createTable(ct)
    } catch {
      case e: ApiException if UCSingleCatalog.isTableAlreadyExists(e) =>
        throw new ViewAlreadyExistsException(ident)
      // A missing schema of a view dependency fails the same way, so check the view's own schema.
      case e: ApiException
          if UCSingleCatalog.isNamespaceNotFound(e) && !namespaceExists(ident.namespace()) =>
        throw new NoSuchNamespaceException(Array(name(), ident.namespace().head))
    }
    loadView(ident)
  }

  /**
   * `CREATE OR REPLACE VIEW`: `view` is not based on a loaded view, so the replace is conditional
   * on the row it reads. Over a table, `createView` fails and Spark reports its "cannot replace a
   * table with a view" error.
   */
  override def createOrReplaceView(ident: Identifier, view: View): View =
    try {
      replaceExistingView(ident, view, _.getEtag)
    } catch {
      case _: NoSuchViewException => createView(ident, view)
    }

  /**
   * `ALTER VIEW`: conditional on the view that Spark loaded and built `view` from. [[toView]] hides
   * a stored property named like the loaded etag, so keep the stored value.
   */
  override def replaceView(ident: Identifier, view: View): View =
    replaceExistingView(
      ident, view, loadedEtag(view, _), Set(UCTableProperties.VIEW_LOADED_ETAG))

  /**
   * Replaces the view in place with `updateTable`, keeping its ID, owner, and grants. A missing
   * view or a non-view at `ident` is reported as `NoSuchViewException`.
   *
   * The comment, properties, and columns come from `view`, as in Spark's v1 catalog. Without a
   * `COMMENT` the update sends an empty one if the view has a comment, since an omitted comment
   * would keep the old one.
   *
   * The update is conditional on `expectedEtag`, which gets the row read here. A conflict is
   * not retried, since `view` would still be the old one. The properties named in `keptProperties`
   * keep their stored value.
   */
  private def replaceExistingView(
      ident: Identifier,
      view: View,
      expectedEtag: UCTableInfo => String,
      keptProperties: Set[String] = Set.empty): View = {
    val ct = buildCreateViewRequest(ident, view)
    val existing = getUCTableLike(ident)
      .filter(t => UCViewTypes.isViewLikeTableType(t.getTableType))
      .getOrElse(throw new NoSuchViewException(ident))
    // updateTable has no table type, so the server validates the definition as the stored type.
    if (existing.getTableType != ct.getTableType) {
      throw new UnsupportedOperationException(
        s"Cannot replace the ${existing.getTableType} $ident with a ${ct.getTableType}; " +
          "drop it and create it again")
    }
    Option(existing.getProperties).foreach(_.asScala.foreach { case (k, v) =>
      if (keptProperties(k)) ct.putPropertiesItem(k, v)
    })
    val update = new UpdateTable()
      .properties(ct.getProperties)
      .expectedEtag(expectedEtag(existing))
    // An empty comment clears the old one; a view that has none keeps none.
    Option(ct.getComment)
      .orElse(Option(existing.getComment).map(_ => ""))
      .foreach(update.comment)
    // `ALTER VIEW ... SET/UNSET TBLPROPERTIES` keeps the definition, and passes no dependencies
    // (Spark 4.2) or the stored ones (Spark 4.3). Leave the stored definition and dependencies
    // alone then, since the server re-checks the dependencies it is sent: a metric view's YAML has
    // none to derive, and a plain view's may name a dropped source table.
    // The same query text under another schema names other tables, so compare the lineage sent
    // (Spark's, or derived from the query text) with the stored one. Null means it could not be
    // derived, and then the stored lineage stays. So does none: a view created without lineage
    // has nothing to compare with.
    val definitionChanged = ct.getViewDefinition != existing.getViewDefinition
    if (definitionChanged || dependenciesDiffer(ct, existing)) {
      update.viewDefinition(ct.getViewDefinition).viewDependencies(ct.getViewDependencies)
    }
    // Columns follow the definition, so a property-only change does not write back columns that
    // a concurrent replace changed. A replace with the same query can still change column comments.
    if (definitionChanged || columnsDiffer(ct.getColumns, existing.getColumns)) {
      update.columns(ct.getColumns)
    }
    try {
      toView(tablesApi.updateTable(UCSingleCatalog.fullTableNameForApi(this.name, ident), update))
    } catch {
      // The view was dropped after the read above.
      case e: ApiException if UCSingleCatalog.hasErrorCode(e, "TABLE_NOT_FOUND") =>
        throw new NoSuchViewException(ident)
      // The client resends a request after a 5xx, so the conflict may be with this same update.
      case e: ApiException if UCSingleCatalog.hasErrorCode(e, "UPDATE_REQUIREMENT_CONFLICT") =>
        // The server replaces the dependencies with the definition, and keeps them otherwise.
        val dependencies =
          if (update.getViewDefinition != null) update.getViewDependencies
          else existing.getViewDependencies
        getUCTableLike(ident).filter(isReplacedBy(_, ct, dependencies)).map(toView).getOrElse(
          throw new util.ConcurrentModificationException(
            s"The view $ident was changed concurrently; run the statement again", e))
      // FAILED_PRECONDITION and UNIMPLEMENTED also come back when a table replaced the view after
      // the read above, so re-read to tell that apart from another precondition or an older server.
      case e: ApiException
          if UCSingleCatalog.hasErrorCode(e, "FAILED_PRECONDITION") ||
            UCSingleCatalog.hasErrorCode(e, "UNIMPLEMENTED") =>
        if (!isViewNow(ident)) throw new NoSuchViewException(ident)
        if (UCSingleCatalog.hasErrorCode(e, "UNIMPLEMENTED")) {
          throw new UnsupportedOperationException(
            "Replacing the view needs a newer Unity Catalog server", e)
        }
        throw e
    }
  }

  private def dependenciesDiffer(requested: CreateTable, stored: UCTableInfo): Boolean = {
    val storedDependencies = dependencyNames(stored.getViewDependencies)
    requested.getViewDependencies != null && storedDependencies.nonEmpty &&
      dependencyNames(requested.getViewDependencies) != storedDependencies
  }

  /** Whether `stored` is already the view that `requested` describes, with `dependencies`. */
  private def isReplacedBy(
      stored: UCTableInfo,
      requested: CreateTable,
      dependencies: UCDependencyList): Boolean =
    stored.getTableType == requested.getTableType &&
      stored.getViewDefinition == requested.getViewDefinition &&
      stored.getProperties == requested.getProperties &&
      Option(stored.getComment).getOrElse("") == Option(requested.getComment).getOrElse("") &&
      dependencyNames(stored.getViewDependencies) == dependencyNames(dependencies) &&
      !columnsDiffer(requested.getColumns, stored.getColumns)

  /**
   * The etag that [[toView]] put in the properties of the view Spark loaded. An older server sends
   * none, and then the update is unconditional. Otherwise it is missing only if the statement unset
   * the property.
   */
  private def loadedEtag(view: View, existing: UCTableInfo): String =
    if (existing.getEtag == null) null
    else Option(view.properties().get(UCTableProperties.VIEW_LOADED_ETAG)).getOrElse(
      throw new IllegalArgumentException(
        s"The view property ${UCTableProperties.VIEW_LOADED_ETAG} is set by the connector " +
          "and cannot be changed"))

  private def isViewNow(ident: Identifier): Boolean =
    getUCTableLike(ident).exists(t => UCViewTypes.isViewLikeTableType(t.getTableType))

  private def buildCreateViewRequest(ident: Identifier, view: View): CreateTable = {
    UCSingleCatalog.checkSingleLevelNamespace(ident)
    val properties: util.Map[String, String] = view.properties()
    // A plain `CREATE VIEW` may omit PROP_TABLE_TYPE; treat that as a regular VIEW.
    val sparkTableType =
      Option(properties.get(TableCatalog.PROP_TABLE_TYPE)).getOrElse(TableSummary.VIEW_TABLE_TYPE)
    val ucTableType = UCViewTypes.sparkViewTypeToUcTableType(sparkTableType).getOrElse {
      throw new ApiException(
        s"Unity Catalog does not support creating $sparkTableType via ViewCatalog.createView")
    }

    val ct = new CreateTable()
      .name(ident.name())
      .schemaName(ident.namespace().head)
      .catalogName(this.name)
      .tableType(ucTableType)
      .viewDefinition(view.queryText())

    Option(properties.get(TableCatalog.PROP_COMMENT)).foreach(ct.setComment)
    // Spark fills `viewDependencies()` only for metric views; for a plain view we derive them from
    // the query text:
    //  - derived (possibly empty, e.g. `SELECT 1`) -> send the list.
    //  - derivation failed (`None`) -> leave unset (null) so the server can decide. An empty list
    //    would wrongly persist "no dependencies", making the view unreadable where lineage is
    //    validated at read time.
    val ucDeps = Option(view.viewDependencies()) match {
      case Some(deps) => Some(toUcDependencyList(deps))
      case None =>
        UCViewDependencies
          .derive(view.queryText(), view.currentCatalog(), view.currentNamespace().toSeq)
          .map(ucDependencyListFromNames)
    }
    ucDeps.foreach(ct.setViewDependencies)
    ct.setColumns(buildColumnInfos(view, convertDataTypeToTypeName).asJava)

    val propertiesToServer = new util.HashMap[String, String]()
    properties.asScala.foreach { case (k, v) =>
      if (UCTableProperties.shouldPersistProperty(k) &&
          k != UCTableProperties.VIEW_LOADED_ETAG) {
        propertiesToServer.put(k, v)
      }
    }
    view.sqlConfigs().asScala.foreach { case (k, v) =>
      propertiesToServer.put(CatalogTable.VIEW_SQL_CONFIG_PREFIX + k, v)
    }
    // `UNSUPPORTED` is the metric-view sentinel, not a persistable mode; skip it and let the read
    // path default to compensation.
    Option(view.schemaMode())
      .filter(_ != SchemaUnsupported.toString)
      .foreach(m => propertiesToServer.put(CatalogTable.VIEW_SCHEMA_MODE, m))
    UCViewProperties.addQueryColumnNames(propertiesToServer, view.queryColumnNames())
    Option(view.currentCatalog()).foreach { catalog =>
      UCViewProperties.addCreationContext(
        propertiesToServer,
        catalog,
        view.currentNamespace())
    }
    ct.setProperties(propertiesToServer)
    ct
  }

  override def dropView(ident: Identifier): Boolean = {
    val t = getUCTableLike(ident) match {
      case Some(t) => t
      case None => return false
    }
    // Known limitation: a listed-but-unmapped view kind (e.g. MATERIALIZED_VIEW, `None` in
    // `viewLikeUcTypes`) is rejected here AND by `UCProxy.dropTable` (which passive-filters all
    // `isViewLikeTableType` rows), so such a row is not droppable through this connector and a
    // `DROP ... IF EXISTS` no-ops. This is intentional: the connector treats unsupported view
    // kinds as uniformly inert (no load / create / drop) rather than allowing a drop of a kind it
    // can't otherwise handle. Revisit when MATERIALIZED_VIEW becomes a supported (mapped) kind.
    if (!UCViewTypes.isViewCommandsSupportedTableType(t.getTableType)) {
      return false
    }
    // `deleteTable` returns the (empty) response body, not an HTTP status; a real failure throws
    // ApiException. Issue the delete for its side effect and report success.
    tablesApi.deleteTable(UCSingleCatalog.fullTableNameForApi(this.name, ident))
    true
  }

  /** Renames a view within its schema, as [[UCProxy.renameTable]] renames a table. */
  override def renameView(oldIdent: Identifier, newIdent: Identifier): Unit =
    renameInSchema(
      oldIdent,
      newIdent,
      new NoSuchViewException(oldIdent),
      new ViewAlreadyExistsException(_))

  /**
   * Builds a Spark `View` from a UC `UCTableInfo` for view-like rows. Round-trips
   * dataType / nullable / comment / metadata via the in-connector [[UCColumnConversions]]
   * helper.
   */
  private[spark] def toView(t: UCTableInfo): View = {
    // Guard the columns collection itself (nullable on the wire for a row written by an older or
    // non-Spark client), mirroring the `Option(t.getProperties)` handling below and the per-column
    // `type_json` guard in `parseColumnJson` -- so a missing list degrades to an empty schema
    // rather than NPE-ing out of `loadView` / `loadRelation`.
    // A REST client may set a column comment only in `ColumnInfo.comment`, so prefer it over the
    // one in `type_json`; otherwise a property-only `ALTER VIEW` writes the columns back without it.
    val columns = Option(t.getColumns).map(_.asScala).getOrElse(Seq.empty).map { col =>
      val parsed = UCColumnConversions.parseColumnJson(col.getTypeJson)
      Column.create(
        parsed.name(),
        parsed.dataType(),
        parsed.nullable(),
        Option(col.getComment).getOrElse(parsed.comment()),
        parsed.metadataInJSON())
    }.toArray

    val props = new util.HashMap[String, String]()
    Option(t.getProperties).foreach(props.putAll)
    val sqlConfigs = UCViewProperties.extractSqlConfigs(props)
    // Metric views have no persisted mode (createView omits Spark's UNSUPPORTED sentinel), so they
    // must reload as UNSUPPORTED; plain views use the persisted mode or default to compensation.
    val defaultSchemaMode =
      if (t.getTableType == TableType.METRIC_VIEW) SchemaUnsupported.toString
      else SchemaCompensation.toString
    val schemaMode = Option(props.get(CatalogTable.VIEW_SCHEMA_MODE)).getOrElse(defaultSchemaMode)
    val queryColumnNames =
      UCViewProperties.extractQueryColumnNames(props).getOrElse(columns.map(_.name()))
    val (currentCatalog, currentNamespace) =
      UCViewProperties.extractCreationContext(props).getOrElse(
        (t.getCatalogName, Array(t.getSchemaName)))
    // The VIEW_SQL_CONFIG_PREFIX / VIEW_SCHEMA_MODE keys are surfaced via `withSqlConfigs` /
    // `withSchemaMode`; drop them from `props` so they don't also leak into the user-visible
    // `properties()` map and get re-persisted (double-counted) on a createView/replace round-trip.
    UCViewProperties.stripInternalViewProperties(props)
    Option(t.getEtag).foreach(props.put(UCTableProperties.VIEW_LOADED_ETAG, _))

    val builder = new View.Builder()
      .withColumns(columns)
      .withProperties(props)
      .withTableType(UCViewTypes.ucTableTypeToSparkViewType(t.getTableType))
      .withQueryText(t.getViewDefinition)
      .withCurrentCatalog(currentCatalog)
      .withCurrentNamespace(currentNamespace)
      .withSqlConfigs(sqlConfigs)
      .withSchemaMode(schemaMode)
      .withQueryColumnNames(queryColumnNames)
    // An empty comment is what `CREATE OR REPLACE VIEW` without a `COMMENT` stores.
    Option(t.getComment).filter(_.nonEmpty).foreach(builder.withComment)
    Option(t.getViewDependencies).foreach { ucDeps =>
      builder.withViewDependencies(fromUcDependencyList(ucDeps))
    }
    if (columns.exists(c => CharVarcharUtils.hasCharVarchar(c.dataType)))
      new CharVarcharView(builder) else builder.build()
  }

  /**
   * Converts Spark's typed `DependencyList` into the wire-format UC `DependencyList`.
   * Only `TableDependency` is translated; the connector does not yet emit function
   * dependencies even though the UC server can persist them. The conversion is dot-flatten
   * lossy for identifiers with literal `.`, matching the wire format used by the UC server.
   */
  private def toUcDependencyList(sparkDeps: DependencyList): UCDependencyList = {
    val ucDeps = new java.util.ArrayList[UCDependency]()
    sparkDeps.dependencies().foreach {
      case td: TableDependency =>
        ucDeps.add(new UCDependency()
          .table(new UCTableDependency()
            .tableFullName(td.nameParts().mkString("."))))
      case _ =>
      // Function dependencies are not emitted yet; drop.
    }
    new UCDependencyList().dependencies(ucDeps)
  }

  /** The table names a UC dependency list names, ignoring order. */
  private def dependencyNames(deps: UCDependencyList): Set[String] =
    Option(deps).flatMap(d => Option(d.getDependencies)).map(_.asScala.toSet).getOrElse(Set.empty)
      .flatMap(dep => Option(dep.getTable).map(_.getTableFullName))

  /** Builds a wire-format UC `DependencyList` from derived `catalog.schema.table` names. */
  private def ucDependencyListFromNames(fullNames: Seq[String]): UCDependencyList = {
    val ucDeps = new java.util.ArrayList[UCDependency]()
    fullNames.foreach { fullName =>
      ucDeps.add(new UCDependency().table(new UCTableDependency().tableFullName(fullName)))
    }
    new UCDependencyList().dependencies(ucDeps)
  }

  /**
   * Converts the wire-format UC `DependencyList` back into Spark's typed `DependencyList`.
   */
  private def fromUcDependencyList(ucDeps: UCDependencyList): DependencyList = {
    val list = Option(ucDeps.getDependencies)
      .map(_.asScala.toSeq)
      .getOrElse(Seq.empty)
    val sparkDeps: Array[Dependency] = list.flatMap { d =>
      Option(d.getTable).map { td =>
        Dependency.table(td.getTableFullName.split("\\.", -1)).asInstanceOf[Dependency]
      }
    }.toArray
    DependencyList.of(sparkDeps)
  }

  /**
   * Compares view columns, ignoring server-filled fields and redundant CHAR/VARCHAR markers.
   * Rejects an unresolved marker for a stored CHAR/VARCHAR column when replacing a view whose
   * definition is unchanged.
   */
  private def columnsDiffer(
      requested: util.List[ColumnInfo],
      stored: util.List[ColumnInfo]): Boolean = {
    def schema(columns: util.List[ColumnInfo]) =
      Option(columns).map(_.asScala.toSeq).getOrElse(Seq.empty).map { c =>
        def parse(json: String): Option[Column] =
          try Some(UCColumnConversions.parseColumnJson(json))
          catch { case NonFatal(e) => logDebug("Cannot parse column type_json", e); None }
        val json = c.getTypeJson
        val marked = Option(json).filter(_.contains(CharVarcharMarker)).flatMap(parse)
          .filter(col => !CharVarcharUtils.hasCharVarchar(col.dataType) &&
            Option(col.metadataInJSON).exists(metadataMapper.readTree(_).has(CharVarcharMarker)))
        // Compare equivalent declarations on both sides without rewriting STRING plus marker.
        val restored = marked.flatMap { col =>
          val raw = restoreCharVarcharColumn(col)
          Option.when(raw.dataType != col.dataType)(raw)
        }
        if ((columns eq requested) && marked.isDefined && restored.isEmpty &&
            Option(stored).exists(_.asScala.exists { previous =>
              previous.getName == c.getName && Option(previous.getTypeJson).flatMap(parse)
                .exists(col => CharVarcharUtils.hasCharVarchar(col.dataType))
            })) {
          throw new IllegalArgumentException(
            s"Cannot restore the declared CHAR/VARCHAR type of view column ${c.getName}")
        }
        val (typeText, typeJson) = restored.map { col =>
          val withComment = Column.create(col.name, col.dataType, col.nullable,
            Option(c.getComment).getOrElse(col.comment), col.metadataInJSON)
          (col.dataType.catalogString, UCColumnConversions.buildColumnJson(withComment))
        }.getOrElse((c.getTypeText, withoutMarker(json)))
        (c.getName, typeText, typeJson, c.getNullable, c.getComment)
      }
    schema(requested) != schema(stored)
  }

  /**
   * Builds the UC column-info list for `createView` from a Spark `View`. Preserves
   * nullability, comment, and the
   * canonical Spark column JSON in `typeJson` so column-level analyzer metadata
   * (`metric_view.type`, `metric_view.expr`) survives the round-trip through Unity Catalog.
   *
   * This intentionally mirrors the column loop in `UCProxy.createTable` (shared file), but
   * operates on the Spark V2 `View` / `Column` surface that only exists on Spark 4.2. The
   * shared `UCProxy.createTable` works on `StructType` / `StructField` (via `toStructFieldJson`)
   * and cannot reference these V2 types, so the two loops cannot be merged without breaking the
   * 4.0/4.1 builds -- the near-duplication is a consequence of the cross-Spark type split.
   * Spark's `View` API does not expose partition transforms.
   */
  private def buildColumnInfos(
      view: View,
      convertDataTypeToTypeName: DataType => ColumnTypeName): Seq[ColumnInfo] = {
    // Keep a loaded CharVarcharView's stored columns directly (preserves unparseable metadata
    // and stored markers). For a View rebuilt from `loaded.columns()`, restore CHAR/VARCHAR.
    val columns = view match {
      case loaded: CharVarcharView => loaded.declaredColumns
      case _ => view.columns().map(restoreCharVarcharColumn)
    }
    columns.toSeq.zipWithIndex.map { case (col, i) =>
      val column = new ColumnInfo()
      column.setName(col.name)
      column.setNullable(col.nullable)
      column.setTypeText(col.dataType.catalogString)
      column.setTypeName(convertDataTypeToTypeName(col.dataType))
      column.setTypeJson(UCColumnConversions.buildColumnJson(col))
      column.setPosition(i)
      Option(col.comment).foreach(column.setComment(_))
      column
    }
  }

  // Spark does not expose CHAR_VARCHAR_TYPE_STRING_METADATA_KEY outside org.apache.spark.sql.
  private val CharVarcharMarker = CharVarcharView.Marker
  private val metadataMapper = CharVarcharView.MetadataMapper

  private def withoutMarker(typeJson: String): String =
    if (typeJson == null || !typeJson.contains(CharVarcharMarker)) typeJson
    else try metadataMapper.readTree(typeJson) match {
      case obj: ObjectNode => obj.get("metadata") match {
        case meta: ObjectNode if meta.has(CharVarcharMarker) &&
            CharVarcharUtils.hasCharVarchar(DataType.fromJson(obj.get("type").toString)) =>
          meta.remove(CharVarcharMarker)
          obj.toString
        case _ => typeJson
      }
      case _ => typeJson
    } catch { case NonFatal(e) => logDebug("Cannot parse column type_json", e); typeJson }

  private def restoreCharVarcharColumn(col: Column): Column = {
    val metaJson = col.metadataInJSON
    if (CharVarcharUtils.hasCharVarchar(col.dataType) || metaJson == null ||
        !metaJson.contains(CharVarcharMarker)) return col
    try metadataMapper.readTree(metaJson) match {
      case meta: ObjectNode =>
        Option(meta.get(CharVarcharMarker)).filter(_.isTextual).flatMap { marker =>
          restoreCharVarcharType(col.dataType, CharVarcharView.parseMarkerType(marker.asText()))
        }.filter(_ != col.dataType).map { restored =>
          meta.remove(CharVarcharMarker)
          Column.create(col.name, restored, col.nullable, col.comment, meta.toString)
        }.getOrElse(col)
      case _ => col
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cannot restore CHAR/VARCHAR of ${col.name}; storing ${col.dataType.sql}", e)
        col
    }
  }

  // Merge CHAR/VARCHAR leaves only when the full shape and collations match, preserving nested
  // field nullability, metadata, and array/map nullability flags.
  private def restoreCharVarcharType(current: DataType, raw: DataType): Option[DataType] =
    (current, raw) match {
      case (c: StringType, r: CharType) if c == r.toStringType => Some(r)
      case (c: StringType, r: VarcharType) if c == r.toStringType => Some(r)
      case (ArrayType(ce, containsNull), ArrayType(re, _)) =>
        restoreCharVarcharType(ce, re).map(ArrayType(_, containsNull))
      case (MapType(ck, cv, valueContainsNull), MapType(rk, rv, _)) =>
        for (k <- restoreCharVarcharType(ck, rk); v <- restoreCharVarcharType(cv, rv))
          yield MapType(k, v, valueContainsNull)
      case (StructType(cf), StructType(rf))
          if cf.length == rf.length && cf.zip(rf).forall(p => p._1.name == p._2.name) =>
        val fields = cf.zip(rf).map { case (c, r) =>
          restoreCharVarcharType(c.dataType, r.dataType).map(dt => c.copy(dataType = dt))
        }
        if (fields.forall(_.isDefined)) Some(StructType(fields.map(_.get))) else None
      case (c, r) if c == r => Some(c)
      case _ => None
    }
}

/** Loaded view for CHAR/VARCHAR: Spark cannot encode them in `columns()`, so default
 * `columns()` maps them to STRING + marker (as Spark's session catalog does); with
 * `preserveCharVarcharTypeInfo=true` it returns stored columns unchanged. */
private[spark] final class CharVarcharView(builder: View.Builder) extends View(builder) {
  import CharVarcharView._

  def declaredColumns: Array[Column] = super.columns()

  override def columns(): Array[Column] =
    if (SQLConf.get.preserveCharVarcharTypeInfo) declaredColumns
    else declaredColumns.map {
      case c if CharVarcharUtils.hasCharVarchar(c.dataType) =>
        val metadata = Option(c.metadataInJSON)
          .map(MetadataMapper.readTree(_).asInstanceOf[ObjectNode])
          .getOrElse(MetadataMapper.createObjectNode())
        metadata.put(Marker, markerType(c.dataType))
        Column.create(c.name, CharVarcharUtils.replaceCharVarcharWithString(c.dataType),
          c.nullable, c.comment, metadata.toString)
      case c => c
    }
}

private[spark] object CharVarcharView {
  val Marker = "__CHAR_VARCHAR_TYPE_STRING"
  val MetadataMapper = new ObjectMapper()

  private val markerConf = {
    val conf = new SQLConf()
    conf.setConfString("spark.sql.timestampType", "TIMESTAMP_LTZ")
    conf
  }

  // A marker comes from catalog type text, where `timestamp` always means LTZ.
  def parseMarkerType(marker: String): DataType =
    SQLConf.withExistingConf(markerConf)(DataType.fromDDL(marker))

  // Spark's catalogString leaves struct field names unquoted, which can make the marker unreadable.
  private def markerType(dt: DataType): String = dt match {
    case ArrayType(element, _) => s"array<${markerType(element)}>"
    case MapType(key, value, _) => s"map<${markerType(key)},${markerType(value)}>"
    case s: StructType =>
      s.fields.map { field =>
        val name = org.apache.spark.sql.catalyst.util.QuotingUtils.quoteIfNeeded(field.name)
        s"$name:${markerType(field.dataType)}"
      }.mkString("struct<", ",", ">")
    case _ => dt.catalogString
  }
}
