package io.unitycatalog.spark

import java.net.URI

import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.connector.catalog.{CatalogNotFoundException, CatalogPlugin}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Test

class UCViewDependenciesSuite {

  /** The session's catalogs and whether each is a UC one; `ext` has nested namespaces. */
  private val catalogs =
    Map("main" -> true, "other" -> true, "spark_catalog" -> false, "ext" -> false)

  private def deps(sql: String, currentCatalog: String = "main"): Seq[String] =
    UCViewDependencies.collectTableDependencies(
      CatalystSqlParser.parsePlan(sql),
      currentCatalog,
      Seq("default"),
      caseSensitive = false,
      isUCCatalog = catalogs.get)

  @Test
  def qualifiesUnqualifiedNameWithCatalogAndNamespace(): Unit =
    assertEquals(Seq("main.default.numbers"), deps("SELECT * FROM numbers"))

  @Test
  def qualifiesTwoPartNameWithCatalog(): Unit =
    assertEquals(Seq("main.sales.numbers"), deps("SELECT * FROM sales.numbers"))

  @Test
  def keepsThreePartNameAsIs(): Unit =
    assertEquals(Seq("other.sales.numbers"), deps("SELECT * FROM other.sales.numbers"))

  @Test
  def collectsBothJoinSources(): Unit =
    assertEquals(
      Set("main.default.a", "main.default.b"),
      deps("SELECT * FROM a JOIN b ON a.id = b.id").toSet)

  @Test
  def collectsRelationInsideWhereSubquery(): Unit =
    assertEquals(
      Set("main.default.a", "main.default.b"),
      deps("SELECT * FROM a WHERE id IN (SELECT id FROM b)").toSet)

  @Test
  def collectsBothUnionSources(): Unit =
    assertEquals(
      Set("main.default.a", "main.default.b"),
      deps("SELECT * FROM a UNION SELECT * FROM b").toSet)

  @Test
  def deduplicatesRepeatedReferences(): Unit =
    assertEquals(Seq("main.default.a"), deps("SELECT * FROM a UNION ALL SELECT * FROM a"))

  @Test
  def dropsReferencesWithMoreThanThreeParts(): Unit =
    assertTrue(deps("SELECT * FROM a.b.c.d").isEmpty)

  @Test
  def dropsFilesReadByPath(): Unit =
    assertEquals(
      Seq("main.default.a"),
      deps("SELECT * FROM a JOIN parquet.`s3://bucket/dir` JOIN delta.`/tmp/table`"))

  @Test
  def dropsTablesOfNonUCCatalogs(): Unit =
    assertEquals(
      Seq("main.default.a"),
      deps("SELECT * FROM a JOIN spark_catalog.default.b"))

  @Test
  def keepsTablesOfAnotherUCCatalog(): Unit =
    assertEquals(Seq("main.default.a", "other.s.b"), deps("SELECT * FROM a JOIN other.s.b"))

  @Test
  def viewOverOnlyNonUCSourcesHasNoDependencies(): Unit =
    assertEquals(
      Seq.empty,
      deps("SELECT * FROM spark_catalog.default.b JOIN parquet.`/tmp/dir` USING (id)"))

  @Test
  def dropsUnqualifiedNamesUnderANonUCCurrentCatalog(): Unit =
    assertEquals(
      Seq.empty,
      deps("SELECT * FROM b", currentCatalog = "spark_catalog"))

  @Test
  def dropsNestedNamespaceOfANonUCCurrentCatalogAndKeepsUCTables(): Unit =
    // `nest` is no catalog, so Spark reads `ext.nest.s.t`.
    assertEquals(
      Seq("main.s.a"),
      deps("SELECT * FROM nest.s.t JOIN main.s.a USING (id)", currentCatalog = "ext"))

  @Test
  def threePartNameOfAnUnknownCatalogUnderAUCCatalogIsNotDropped(): Unit =
    // UC has no nested namespaces, so `missing` can only be a catalog the session lacks.
    assertThrows(
      classOf[IllegalArgumentException],
      () => deps("SELECT * FROM a JOIN missing.s.b"))

  @Test
  def doesNotLeakCteAliasAsDependency(): Unit =
    assertEquals(Seq("main.default.t"), deps("WITH c AS (SELECT * FROM t) SELECT * FROM c"))

  @Test
  def resolvesChainedCtesInDeclarationOrderWithoutLeaking(): Unit =
    assertEquals(
      Seq("main.default.t1"),
      deps("WITH a AS (SELECT * FROM t1), b AS (SELECT * FROM a) SELECT * FROM b"))

  @Test
  def doesNotLeakRecursiveCteSelfReference(): Unit =
    assertTrue(
      deps("WITH RECURSIVE r AS (SELECT 1 UNION ALL SELECT * FROM r) SELECT * FROM r").isEmpty)

  @Test
  def keepsBaseTableInRecursiveCteWithoutLeakingSelfReference(): Unit =
    assertEquals(
      Seq("main.default.t"),
      deps("WITH RECURSIVE r AS (SELECT * FROM t UNION ALL SELECT * FROM r) SELECT * FROM r"))

  private class OtherCatalog extends CatalogPlugin {
    override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {}
    override def name(): String = "other"
  }

  private val server = URI.create("https://uc.example/")

  @Test
  def nameThatIsNoCatalogIsReportedAsSuch(): Unit =
    assertEquals(
      None,
      UCViewDependencies.isUCCatalogOnServer(
        name =>
          throw new CatalogNotFoundException(
            "CATALOG_NOT_FOUND",
            Map("catalogName" -> name, "config" -> s"spark.sql.catalog.$name")),
        "missing",
        server))

  @Test
  def catalogThatFailsToLoadIsNotTreatedAsNonUC(): Unit = {
    // A catalog that is configured but fails to load may still be a UC catalog of the view's server,
    // so the failure must not quietly drop its tables from the lineage.
    assertThrows(
      classOf[IllegalArgumentException],
      () =>
        UCViewDependencies.isUCCatalogOnServer(
          _ => throw new IllegalArgumentException("catalog fails to load"),
          "broken",
          server))
  }

  @Test
  def catalogOfAnotherKindIsNotUC(): Unit =
    assertEquals(
      Some(false),
      UCViewDependencies.isUCCatalogOnServer(_ => new OtherCatalog, "other", server))

  @Test
  def dependenciesAreUnknownWhenACatalogFailsToLoad(): Unit =
    assertEquals(
      None,
      UCViewDependencies.deriveFromPlan(
        CatalystSqlParser.parsePlan("SELECT * FROM a JOIN missing.s.b"),
        "main",
        Seq("default"),
        caseSensitive = false,
        name =>
          if (name == "missing") throw new IllegalArgumentException("catalog not configured")
          else new OtherCatalog,
        server))

  @Test
  def dependenciesAreDerivedWhenEveryCatalogLoads(): Unit =
    assertEquals(
      Some(Seq.empty),
      UCViewDependencies.deriveFromPlan(
        CatalystSqlParser.parsePlan("SELECT * FROM a JOIN spark_catalog.default.b"),
        "main",
        Seq("default"),
        caseSensitive = false,
        _ => new OtherCatalog,
        server))

  @Test
  def sameServerIgnoresCaseOfSchemeAndHost(): Unit =
    assertTrue(
      UCViewDependencies.sameServer(
        URI.create("https://uc.example"),
        URI.create("HTTPS://UC.EXAMPLE/")))

  @Test
  def sameServerTreatsDefaultPortAsOmitted(): Unit = {
    assertTrue(
      UCViewDependencies.sameServer(
        URI.create("https://uc.example"),
        URI.create("https://UC.EXAMPLE:443/")))
    assertTrue(
      UCViewDependencies.sameServer(
        URI.create("http://uc.example:80/api"),
        URI.create("http://uc.example/api/")))
  }

  @Test
  def sameServerNormalizesThePath(): Unit =
    assertTrue(
      UCViewDependencies.sameServer(
        URI.create("http://uc.example:8080/a/./b/"),
        URI.create("http://uc.example:8080/a/b")))

  @Test
  def differentPortHostOrPathIsAnotherServer(): Unit = {
    assertFalse(
      UCViewDependencies.sameServer(
        URI.create("http://uc.example:8080"),
        URI.create("http://uc.example:8081")))
    assertFalse(
      UCViewDependencies.sameServer(
        URI.create("https://uc.example"),
        URI.create("https://other.example")))
    assertFalse(
      UCViewDependencies.sameServer(
        URI.create("https://uc.example/a"),
        URI.create("https://uc.example/b")))
    assertFalse(
      UCViewDependencies.sameServer(
        URI.create("http://uc.example"),
        URI.create("https://uc.example")))
  }
}
