package io.unitycatalog.server.service.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.utils.IcebergViewTestUtils;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.ImmutableCreateViewRequest;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.ViewRepresentation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ViewMetadataServiceTest {
  private static TableInfo view(CreateViewRequest request) {
    return new TableInfo()
        .tableId(UUID.randomUUID().toString())
        .createdAt(100L)
        .updatedAt(100L)
        .viewDefinition(ViewMetadataService.sparkSql(request.viewVersion()))
        .columns(IcebergSchemaConverter.toColumnInfos(request.schema()))
        .properties(ViewMetadataService.nativeProperties(request))
        .icebergViewContext(ViewMetadataService.context(request.viewVersion()));
  }

  @Test
  void rejectsUnsupportedCreateState() {
    var request = IcebergViewTestUtils.request("v", "spark", "select 1 as id");
    var spark = request.viewVersion().representations().get(0);
    var trino = ImmutableSQLViewRepresentation.builder().dialect("trino").sql("select 1").build();
    for (List<ViewRepresentation> representations :
        List.<List<ViewRepresentation>>of(
            List.of(),
            List.of(trino),
            List.of(spark, spark),
            List.of(spark, trino),
            List.of(ImmutableSQLViewRepresentation.builder().dialect("spark").sql(" ").build()),
            List.of((ViewRepresentation) () -> "custom"))) {
      var version =
          ImmutableViewVersion.builder()
              .from(request.viewVersion())
              .representations(representations)
              .build();
      assertThatThrownBy(() -> ViewMetadataService.sparkSql(version))
          .isInstanceOf(BadRequestException.class);
    }
    for (var invalid :
        List.of(
            ImmutableCreateViewRequest.builder().from(request).location("file:/untrusted").build(),
            ImmutableCreateViewRequest.builder()
                .from(request)
                .properties(Map.of("view.iceberg", "true"))
                .build(),
            ImmutableCreateViewRequest.builder().from(request).schema(new Schema()).build(),
            ImmutableCreateViewRequest.builder()
                .from(request)
                .viewVersion(
                    ImmutableViewVersion.builder()
                        .from(request.viewVersion())
                        .defaultNamespace(Namespace.of("a", "b"))
                        .build())
                .build())) {
      assertThatThrownBy(() -> ViewMetadataService.nativeProperties(invalid))
          .isInstanceOf(BadRequestException.class);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 19})
  void catalogAssignsTheInitialVersionAndHistory(int requestedVersion) {
    var request = IcebergViewTestUtils.request("v", "spark", "select 1 as id");
    var version =
        ImmutableViewVersion.builder()
            .from(request.viewVersion())
            .versionId(requestedVersion)
            .build();
    var metadata =
        ViewMetadataService.from(
            view(ImmutableCreateViewRequest.builder().from(request).viewVersion(version).build()),
            true);
    assertThat(metadata.currentVersion().versionId()).isEqualTo(1);
    assertThat(metadata.currentVersion().timestampMillis()).isEqualTo(100L);
    assertThat(metadata.history()).hasSize(1);
    assertThat(metadata.history().get(0).versionId()).isEqualTo(1);
  }

  @Test
  void metadataLocationIsStableAndTracksDefinitionAndPropertyChanges() {
    var stored = view(IcebergViewTestUtils.request("v", "spark", "select 1 as id"));
    var first = ViewMetadataService.from(stored, true);
    assertThat(ViewMetadataService.from(stored, true).metadataFileLocation())
        .isEqualTo(first.metadataFileLocation());
    stored.viewDefinition("select 2 as id");
    var changed = ViewMetadataService.from(stored, true);
    assertThat(changed.metadataFileLocation()).isNotEqualTo(first.metadataFileLocation());
    assertThat(ViewMetadataService.sparkSql(changed.currentVersion())).isEqualTo("select 2 as id");
    stored.putPropertiesItem("tag", "value");
    var tagged = ViewMetadataService.from(stored, true);
    assertThat(tagged.metadataFileLocation()).isNotEqualTo(changed.metadataFileLocation());
    stored.updatedAt(101L);
    assertThat(ViewMetadataService.from(stored, true).currentVersion().timestampMillis())
        .isEqualTo(100L);
    assertThat(ViewMetadataService.from(stored, true).history().get(0).timestampMillis())
        .isEqualTo(100L);
    assertThat(ViewMetadataService.from(stored, true).metadataFileLocation())
        .isNotEqualTo(tagged.metadataFileLocation());
  }

  @Test
  void preservesOptionalCatalogAndNamespaceWithVerbatimSql() {
    var request = IcebergViewTestUtils.request("v", "spark", "SELECT x FROM source /* verbatim */");
    for (String catalog : new String[] {null, "saved_catalog"}) {
      for (Namespace namespace : List.of(Namespace.empty(), Namespace.of("source_ns"))) {
        var version =
            ImmutableViewVersion.builder()
                .from(request.viewVersion())
                .defaultCatalog(catalog)
                .defaultNamespace(namespace)
                .build();
        var stored =
            view(ImmutableCreateViewRequest.builder().from(request).viewVersion(version).build());
        assertThat(stored.getProperties().containsKey("view.catalogAndNamespace.part.0"))
            .isEqualTo(catalog != null);
        assertThat(stored.getProperties().containsKey("view.catalogAndNamespace.numParts"))
            .isEqualTo(catalog != null);
        var metadata = ViewMetadataService.from(stored, true);
        assertThat(metadata.currentVersion().defaultCatalog()).isEqualTo(catalog);
        assertThat(metadata.currentVersion().defaultNamespace()).isEqualTo(namespace);
        assertThat(ViewMetadataService.sparkSql(metadata.currentVersion()))
            .isEqualTo("SELECT x FROM source /* verbatim */");
        assertThat(metadata.properties())
            .doesNotContainKeys("view.iceberg", "view.query.out.numCols");
      }
    }
  }

  @Test
  void queryOutputNamesKeepTheirSuppliedOrder() {
    var request =
        ImmutableCreateViewRequest.builder()
            .from(IcebergViewTestUtils.request("v", "spark", "select 1 as a, 2 as b"))
            .schema(
                new Schema(
                    Types.NestedField.optional(1, "first", Types.LongType.get()),
                    Types.NestedField.optional(2, "second", Types.LongType.get())))
            .properties(Map.of("spark.query-column-names", "a,b"))
            .build();
    assertThat(ViewMetadataService.nativeProperties(request))
        .containsEntry("view.query.out.col.0", "a")
        .containsEntry("view.query.out.col.1", "b");
    for (String names : List.of("", "a", "a,b,c", "a,")) {
      var invalid =
          ImmutableCreateViewRequest.builder()
              .from(request)
              .properties(Map.of("spark.query-column-names", names))
              .build();
      assertThatThrownBy(() -> ViewMetadataService.nativeProperties(invalid))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("spark.query-column-names");
    }
  }

  @Test
  void propertyBoundsMatchNativeStorage() {
    var request = IcebergViewTestUtils.request("v", "spark", "select 1 as id");
    for (var properties :
        List.of(
            Map.of("a".repeat(256), "x"),
            Map.of("a\0b", "x"),
            Map.of("key", "a\0b"),
            Map.of("comment", "x".repeat(65536)))) {
      var invalid =
          ImmutableCreateViewRequest.builder().from(request).properties(properties).build();
      assertThatThrownBy(() -> ViewMetadataService.nativeProperties(invalid))
          .isInstanceOf(BadRequestException.class);
    }
    String oversizedText = "x".repeat(16777216);
    var largeProperty =
        ImmutableCreateViewRequest.builder()
            .from(request)
            .properties(Map.of("key", oversizedText))
            .build();
    assertThatThrownBy(() -> ViewMetadataService.nativeProperties(largeProperty))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("View property value");
    var largeSql =
        ImmutableViewVersion.builder()
            .from(request.viewVersion())
            .representations(
                List.of(
                    ImmutableSQLViewRepresentation.builder()
                        .dialect("spark")
                        .sql(oversizedText)
                        .build()))
            .build();
    assertThatThrownBy(() -> ViewMetadataService.sparkSql(largeSql))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("View SQL");
    var valid =
        ImmutableCreateViewRequest.builder()
            .from(request)
            .properties(Map.of("x".repeat(255), "value", "comment", "x".repeat(65535)))
            .build();
    assertThat(ViewMetadataService.nativeProperties(valid)).containsKey("x".repeat(255));
  }

  @Test
  void nativeReadersDeriveOneStableInlineSnapshot() {
    var request = IcebergViewTestUtils.request("v", "spark", "select cast(1 as bigint) as id");
    var stored = view(request).properties(Map.of()).schemaName("source_ns");
    var first = ViewMetadataService.from(stored, false);
    assertThat(
            java.util.stream.IntStream.range(0, 16)
                .parallel()
                .mapToObj(i -> ViewMetadataService.from(stored, false).metadataFileLocation())
                .toList())
        .containsOnly(first.metadataFileLocation());
    assertThat(stored.getProperties()).isEmpty();
    assertThat(stored.getViewDefinition()).isEqualTo("select cast(1 as bigint) as id");
    stored.viewDefinition("select cast(2 as bigint) as id");
    assertThat(ViewMetadataService.from(stored, false).metadataFileLocation())
        .isNotEqualTo(first.metadataFileLocation());
    assertThat(ViewMetadataService.from(stored, false).currentVersion().defaultNamespace())
        .isEqualTo(Namespace.of("source_ns"));
  }

  @Test
  void acceptsTheMinimumPositiveHistorySize() {
    var request =
        ImmutableCreateViewRequest.builder()
            .from(IcebergViewTestUtils.request("v", "spark", "select 1 as id"))
            .properties(Map.of("version.history.num-entries", "1"))
            .build();
    assertThat(ViewMetadataService.nativeProperties(request))
        .containsEntry("version.history.num-entries", "1");
  }

  @Test
  void emptyNamespaceComponentsAreRejectedInsteadOfChangingMeaning() {
    var request = IcebergViewTestUtils.request("v", "spark", "select 1 as id");
    for (String catalog : new String[] {null, "saved_catalog"}) {
      var version =
          ImmutableViewVersion.builder()
              .from(request.viewVersion())
              .defaultCatalog(catalog)
              .defaultNamespace(Namespace.of(""))
              .build();
      assertThatThrownBy(
              () ->
                  ViewMetadataService.nativeProperties(
                      ImmutableCreateViewRequest.builder()
                          .from(request)
                          .viewVersion(version)
                          .build()))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("namespace");
    }
  }

  @Test
  void acceptsTheSqlAndPropertyValueStorageBoundary() {
    String text = "x".repeat(16777215);
    var request = IcebergViewTestUtils.request("v", "spark", "select 1 as id");
    var version =
        ImmutableViewVersion.builder()
            .from(request.viewVersion())
            .representations(
                List.of(
                    ImmutableSQLViewRepresentation.builder().dialect("spark").sql(text).build()))
            .build();
    assertThat(ViewMetadataService.sparkSql(version)).isEqualTo(text);
    assertThat(
            ViewMetadataService.nativeProperties(
                ImmutableCreateViewRequest.builder()
                    .from(request)
                    .properties(Map.of("key", text))
                    .build()))
        .containsEntry("key", text);
  }
}
