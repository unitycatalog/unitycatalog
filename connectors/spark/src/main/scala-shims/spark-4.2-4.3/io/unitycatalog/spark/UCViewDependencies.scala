package io.unitycatalog.spark

import java.net.URI
import java.util.Locale

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnresolvedWith}
import org.apache.spark.sql.connector.catalog.{CatalogNotFoundException, CatalogPlugin, Identifier}

/**
 * Derives the base-table dependency list of a view from its query text, for plain views.
 *
 * Works on the *parsed* (unresolved) plan, not the analyzed one: analyzing would read each base
 * table's log / vend credentials and can rewrite away its catalog identity, dropping the dependency.
 * Best-effort -- derivation failure yields `None` (not an empty list), so the caller can leave the
 * server's `view_dependencies` unset (null) rather than persisting a wrong "no dependencies" list;
 * a successful derivation with no base tables (e.g. `SELECT 1`) yields `Some(Seq.empty)`.
 *
 * Which sources count: the tables of every catalog that is a [[UCSingleCatalog]] with the same
 * server address as the view's catalog ([[sameServer]]), whatever its name, `spark_catalog`
 * included. The server rejects a view with a dependency it cannot find, so tables of other
 * catalogs, tables of a UC catalog on another server, and files read by path are left out.
 */
private[spark] object UCViewDependencies extends Logging {

  /**
   * Returns `Some(deps)` when the query text parses and dependencies could be collected (the list
   * may be empty for a view with no base tables), or `None` when parsing/derivation fails so the
   * caller can send null instead of a misleading empty list.
   */
  def derive(
      queryText: String,
      currentCatalog: String,
      currentNamespace: Seq[String],
      serverUri: URI): Option[Seq[String]] = {
    try {
      val spark = SparkSession.active
      deriveFromPlan(
        spark.sessionState.sqlParser.parsePlan(queryText),
        currentCatalog,
        currentNamespace,
        spark.sessionState.conf.caseSensitiveAnalysis,
        spark.sessionState.catalogManager.catalog,
        serverUri)
    } catch {
      case NonFatal(e) =>
        logWarning(
          s"Failed to derive view dependencies from query text; leaving them unset (null) so the " +
            s"server can decide. Query: $queryText",
          e)
        None
    }
  }

  /**
   * [[derive]] for a parsed query, loading catalogs with `loadCatalog`. `None` when a catalog the
   * query may name cannot be loaded, since its tables may be dependencies on this server.
   */
  private[spark] def deriveFromPlan(
      parsed: LogicalPlan,
      currentCatalog: String,
      currentNamespace: Seq[String],
      caseSensitive: Boolean,
      loadCatalog: String => CatalogPlugin,
      serverUri: URI): Option[Seq[String]] =
    try {
      Some(
        collectTableDependencies(
          parsed,
          currentCatalog,
          currentNamespace,
          caseSensitive,
          name => isUCCatalogOnServer(loadCatalog, name, serverUri)))
    } catch {
      case NonFatal(e) =>
        logWarning(
          "A catalog named in the view's query cannot be loaded, so its dependencies are unknown; " +
            "leaving them unset (null)",
          e)
        None
    }

  /**
   * The dependencies Spark supplied (it does for metric views, from the analyzed query, so every
   * name starts with its catalog) without the tables of catalogs that are not UC ones on the view's
   * server. When a catalog cannot be checked, all names are kept.
   *
   * The result can be empty, and the server requires at least one dependency for a metric view: one
   * that reads no UC table of its own server is rejected on create, and a replace with such a
   * definition fails and leaves the stored view as it was.
   */
  def keepTablesOnServer(names: Seq[Seq[String]], serverUri: URI): Seq[Seq[String]] =
    try {
      val catalogManager = SparkSession.active.sessionState.catalogManager
      names.filter { parts =>
        isUCCatalogOnServer(catalogManager.catalog, parts.head, serverUri).getOrElse(true)
      }
    } catch {
      case NonFatal(e) =>
        logWarning("Failed to check the catalogs of the view's dependencies; keeping them all", e)
        names
    }

  /**
   * Whether `name` is a UC catalog that talks to `serverUri`; `None` when the session has no catalog
   * of that name. Spark's session catalog and a UC catalog of another server are not, so only that
   * name is left out of the dependencies, not the whole list. A catalog that is configured but fails
   * to load throws: its tables cannot be ruled out, and [[derive]] then reports the lineage as
   * unknown (`None`).
   */
  private[spark] def isUCCatalogOnServer(
      loadCatalog: String => CatalogPlugin,
      name: String,
      serverUri: URI): Option[Boolean] =
    try {
      loadCatalog(name) match {
        case uc: UCSingleCatalog => Some(sameServer(uc.serverUri, serverUri))
        case _ => Some(false)
      }
    } catch {
      case _: CatalogNotFoundException => None
    }

  /**
   * Whether two URIs address the same server: scheme and host compare without case, an omitted
   * port equals the scheme's default one (80 for http, 443 for https), and paths compare after
   * normalizing, ignoring a trailing `/`.
   */
  private[spark] def sameServer(a: URI, b: URI): Boolean = {
    def key(uri: URI): (String, String, Int, String) = {
      val n = uri.normalize()
      val scheme = Option(n.getScheme).map(_.toLowerCase(Locale.ROOT)).getOrElse("")
      val port = n.getPort match {
        case -1 if scheme == "http" => 80
        case -1 if scheme == "https" => 443
        case p => p
      }
      val host = Option(n.getHost).map(_.toLowerCase(Locale.ROOT)).getOrElse("")
      val path = Option(n.getRawPath).getOrElse("").stripSuffix("/")
      (scheme, host, port, path)
    }
    a != null && b != null && key(a) == key(b)
  }

  /**
   * Returns the UC tables `parsed` reads. The server rejects a view with a dependency it cannot
   * find, so relations that are not UC tables are left out: files read by a path (a name with a
   * `/`), and tables of a catalog that `isUCCatalog` says is not a UC catalog of the view's server,
   * such as Spark's session catalog. `isUCCatalog` returns `None` for a name that is no catalog.
   *
   * Throws when a relation may be a table of a UC catalog that the session does not configure.
   */
  def collectTableDependencies(
      parsed: LogicalPlan,
      currentCatalog: String,
      currentNamespace: Seq[String],
      caseSensitive: Boolean,
      isUCCatalog: String => Option[Boolean]): Seq[String] = {
    def onServer(catalog: String): Boolean = isUCCatalog(catalog).getOrElse(
      throw new IllegalArgumentException(s"Catalog $catalog is not configured in this session"))

    baseRelations(parsed, Set.empty, caseSensitive)
      .flatMap { parts =>
        val qualified =
          qualify(parts, currentCatalog, currentNamespace, isUCCatalog(_).isDefined)
        // A UC full name is exactly catalog.schema.table; drop anything that can't form one
        // (e.g. a 4-part reference) rather than persisting a name the server would reject.
        if (qualified.size == 3) {
          val ident = Identifier.of(Array(qualified(1)), qualified(2))
          if (UCSingleCatalog.isAddressableTableName(ident) && onServer(qualified.head)) {
            Some(qualified.mkString("."))
          } else {
            logDebug(s"Leaving non-UC relation ${qualified.mkString(".")} out of view dependencies")
            None
          }
        } else if (parts.size == 3 && qualified.size == 4 && onServer(qualified.head)) {
          // UC has no nested namespaces, so the first part is a catalog this session lacks.
          throw new IllegalArgumentException(
            s"Catalog ${parts.head} is not configured in this session")
        } else {
          logWarning(
            s"Skipping view dependency with unexpected name shape: ${qualified.mkString(".")}")
          None
        }
      }
      .distinct
  }

  // `visibleCtes` (normalized) are the CTE names in scope; a single-part relation shadowed by one
  // is skipped rather than reported as a base table.
  private def baseRelations(
      plan: LogicalPlan,
      visibleCtes: Set[String],
      caseSensitive: Boolean): Seq[Seq[String]] = plan match {
    case w: UnresolvedWith =>
      // CTEs resolve in declaration order: each definition sees the ones before it (plus itself
      // under WITH RECURSIVE); the main query sees them all.
      var visible = visibleCtes
      val fromDefinitions = w.cteRelations.flatMap { case (cteName, ctePlan, _) =>
        val name = normalize(cteName, caseSensitive)
        val bodyScope = if (w.allowRecursion) visible + name else visible
        val deps = baseRelations(ctePlan, bodyScope, caseSensitive)
        visible += name
        deps
      }
      fromDefinitions ++ baseRelations(w.child, visible, caseSensitive)

    case r: UnresolvedRelation =>
      val parts = r.multipartIdentifier
      val shadowedByCte =
        parts.lengthCompare(1) == 0 && visibleCtes.contains(normalize(parts.head, caseSensitive))
      if (shadowedByCte) Seq.empty else Seq(parts)

    case other =>
      (other.children ++ other.subqueries).flatMap(baseRelations(_, visibleCtes, caseSensitive))
  }

  private def normalize(name: String, caseSensitive: Boolean): String =
    if (caseSensitive) name else name.toLowerCase(Locale.ROOT)

  // Prefixes an unqualified name with the view's catalog / namespace (UC is catalog.schema.table).
  // Like Spark's `RelationResolution.expandIdentifier`, a name of several parts starts with its
  // catalog only when the first part is one. Otherwise it is in the view's catalog, which can have
  // nested namespaces: `nest.s.t` under catalog `ext` is `ext.nest.s.t`.
  private def qualify(
      parts: Seq[String],
      currentCatalog: String,
      currentNamespace: Seq[String],
      isCatalog: String => Boolean): Seq[String] = {
    val catalog = Option(currentCatalog).filter(_.nonEmpty).toSeq
    val namespace = Option(currentNamespace).getOrElse(Seq.empty)
    if (parts.size == 1) catalog ++ namespace ++ parts
    else if (isCatalog(parts.head)) parts
    else catalog ++ parts
  }
}
