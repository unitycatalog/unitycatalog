package io.unitycatalog.server.service.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.model.TableInfo;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class NativeViewMetadataTest {
  private TableInfo view(Map<String, String> properties) {
    return new TableInfo()
        .tableId(UUID.randomUUID().toString())
        .catalogName("catalog")
        .schemaName("schema")
        .createdAt(123L)
        .viewDefinition("select cast(1 as bigint) as id")
        .comment("a native view")
        .columns(
            IcebergSchemaConverter.toColumnInfos(
                new Schema(Types.NestedField.optional(1, "declared_id", Types.LongType.get()))))
        .properties(properties);
  }

  @Test
  void preservesIdentitySchemaAndCapturedContextWithoutChangingNativeProperties() {
    var properties =
        Map.of(
            "view.catalogAndNamespace.numParts",
            "2",
            "view.catalogAndNamespace.part.0",
            "creation_catalog",
            "view.catalogAndNamespace.part.1",
            "creation_schema",
            "view.query.out.numCols",
            "1",
            "view.query.out.col.0",
            "id",
            "view.schemaMode",
            "COMPENSATION",
            "team",
            "analytics");
    var info = view(properties);
    var metadata = NativeViewMetadata.from(info, "file:/views/");
    assertThat(metadata.uuid()).isEqualTo(info.getTableId());
    assertThat(metadata.currentVersion().defaultCatalog()).isEqualTo("creation_catalog");
    assertThat(metadata.currentVersion().defaultNamespace())
        .isEqualTo(Namespace.of("creation_schema"));
    assertThat(metadata.currentVersion().timestampMillis()).isEqualTo(123L);
    assertThat(metadata.history().get(0).timestampMillis()).isEqualTo(123L);
    assertThat(metadata.schema().findField("declared_id").type()).isEqualTo(Types.LongType.get());
    assertThat(metadata.currentVersion().representations()).hasSize(1);
    assertThat(ViewMetadataService.sparkSql(metadata.currentVersion()))
        .startsWith("SELECT COALESCE(TRY_CAST(struct(*).`id` AS BIGINT)")
        .endsWith(" AS `id` FROM (\nselect cast(1 as bigint) as id\n\n) AS view_source");
    assertThat(metadata.properties())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of("team", "analytics", "comment", "a native view"));
    assertThat(info.getProperties()).isEqualTo(properties);
  }

  @Test
  void userPropertiesCannotSelectTheIrcCreationContext() {
    var properties =
        Map.of("view.iceberg", "true", "view.iceberg.defaultNamespace", "other_schema");
    var info = view(properties);
    assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("Unsupported native view resolution property");
    assertThat(info.getProperties()).isEqualTo(properties);
  }

  @Test
  void fallsBackToDeclaredNamesAndKeepsQueryComments() {
    var info = view(Map.of());
    info.setViewDefinition("SELECT /* note */ 1 AS `select` -- comment\n; ");
    info.setColumns(
        IcebergSchemaConverter.toColumnInfos(
            new Schema(Types.NestedField.optional(1, "select", Types.IntegerType.get()))));
    assertThat(
            ViewMetadataService.sparkSql(
                NativeViewMetadata.from(info, "file:/views/").currentVersion()))
        .startsWith("SELECT COALESCE(TRY_CAST(struct(*).`select` AS INT)")
        .endsWith(
            " AS `select` FROM (\n"
                + "SELECT /* note */ 1 AS `select` -- comment\n\n\n"
                + ") AS view_source");
  }

  @Test
  void rejectsAmbiguousOrSessionDependentColumnReferences() {
    var info =
        view(
            Map.of(
                "view.query.out.numCols",
                "2",
                "view.query.out.col.0",
                "x",
                "view.query.out.col.1",
                "X"));
    info.setColumns(
        IcebergSchemaConverter.toColumnInfos(
            new Schema(
                Types.NestedField.optional(1, "a", Types.LongType.get()),
                Types.NestedField.optional(2, "b", Types.LongType.get()))));
    assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("Ambiguous view query output");
    for (String name : List.of("a.*", "a`b", "${field}")) {
      info.setProperties(
          Map.of(
              "view.query.out.numCols",
              "2",
              "view.query.out.col.0",
              "x",
              "view.query.out.col.1",
              name));
      assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("letters, digits, or underscores");
    }
  }

  @Test
  void rejectsSqlThatCannotBeEmbeddedAsOneQuery() {
    var info = view(Map.of());
    for (String sql :
        List.of(
            " ; ",
            "SELECT 1; -- note",
            "SELECT 1; /* note */",
            "SELECT ';' AS id",
            "SELECT 1; SELECT 2",
            "SELECT '${value}' AS id")) {
      info.setViewDefinition(sql);
      assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("one query");
    }
  }

  @Test
  void usesTheViewSchemaByDefaultAndAllowsCatalogOnlyContext() {
    var info = view(Map.of());
    var metadata = NativeViewMetadata.from(info, "file:/views/");
    assertThat(metadata.currentVersion().defaultCatalog()).isNull();
    assertThat(metadata.currentVersion().defaultNamespace()).isEqualTo(Namespace.of("schema"));
    info.setProperties(
        Map.of(
            "view.catalogAndNamespace.numParts",
            "1",
            "view.catalogAndNamespace.part.0",
            "creation_catalog"));
    info.setUpdatedAt(456L);
    metadata = NativeViewMetadata.from(info, "file:/views/");
    assertThat(metadata.currentVersion().defaultCatalog()).isEqualTo("creation_catalog");
    assertThat(metadata.currentVersion().defaultNamespace()).isEqualTo(Namespace.empty());
    assertThat(metadata.currentVersion().timestampMillis()).isEqualTo(123L);
  }

  @Test
  void rejectsUnrepresentableAndIncompleteNativeResolutionState() {
    for (var properties :
        List.of(
            Map.of("view.sqlConfig.spark.sql.caseSensitive", "true"),
            Map.of("view.schemaMode", "BINDING"),
            Map.of("view.catalogAndNamespace.numParts", "no"),
            Map.of("view.catalogAndNamespace.numParts", "0"),
            Map.of("view.catalogAndNamespace.numParts", "3"),
            Map.of(
                "view.catalogAndNamespace.numParts", "2", "view.catalogAndNamespace.part.0", "c"),
            Map.of(
                "view.catalogAndNamespace.numParts", "1", "view.catalogAndNamespace.part.0", " "),
            Map.of("view.catalogAndNamespace.part.0", "c"),
            Map.of("view.query.out.numCols", "0"),
            Map.of("view.query.out.numCols", "1"),
            Map.of("view.query.out.numCols", "one"),
            Map.of("view.query.out.col.0", "id"))) {
      assertThatThrownBy(() -> NativeViewMetadata.from(view(properties), "file:/views/"))
          .isInstanceOf(BadRequestException.class);
    }
    var info = view(Map.of());
    info.setViewDefinition(" ");
    assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("SQL");
    info.setViewDefinition("select 1");
    info.setColumns(List.of());
    assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("output column");
  }

  @Test
  void nativeHistoryPropertiesDoNotConfigureTheIcebergProjection() {
    for (String value : List.of("0", "-1", "invalid", "2147483648")) {
      var info = view(Map.of("version.history.num-entries", value));
      var metadata = NativeViewMetadata.from(info, "uc://views/test");
      assertThat(metadata.uuid()).isEqualTo(info.getTableId());
      assertThat(metadata.properties()).doesNotContainKey("version.history.num-entries");
      assertThat(info.getProperties()).containsEntry("version.history.num-entries", value);
    }
  }

  @Test
  void supplementaryUnicodeLettersAreValidOutputNames() {
    String name = Character.toString(0x10400);
    var info = view(Map.of("view.query.out.numCols", "1", "view.query.out.col.0", name));
    assertThat(
            ViewMetadataService.sparkSql(
                NativeViewMetadata.from(info, "uc://views/test").currentVersion()))
        .contains("`" + name + "`");
  }

  @Test
  void countErrorsAreNotHiddenByMissingPartsAndSettingsErrorsRemainActionable() {
    for (var properties :
        List.of(
            Map.of(
                "view.catalogAndNamespace.numParts",
                "3",
                "view.catalogAndNamespace.part.0",
                "c",
                "view.catalogAndNamespace.part.1",
                "s",
                "view.catalogAndNamespace.part.2",
                "t"),
            Map.of(
                "view.catalogAndNamespace.numParts",
                "0",
                "view.catalogAndNamespace.part.0",
                "c"))) {
      assertThatThrownBy(() -> NativeViewMetadata.from(view(properties), "uc://views/test"))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("catalog and one namespace");
    }
    assertThatThrownBy(
            () ->
                NativeViewMetadata.from(
                    view(Map.of("view.query.out.numCols", "0", "view.query.out.col.0", "id")),
                    "uc://views/test"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("output count");
    assertThatThrownBy(
            () ->
                NativeViewMetadata.from(
                    view(Map.of("view.sqlConfig.spark.sql.caseSensitive", "true")),
                    "uc://views/test"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("spark.sql.caseSensitive")
        .hasMessageContaining("Unity Catalog");
  }

  @Test
  void ownershipUpdatesDoNotRewriteVersionCreationTime() {
    var info = view(Map.of());
    var before = NativeViewMetadata.from(info, "uc://views/test");
    info.owner("new_owner").updatedAt(456L);
    var after = NativeViewMetadata.from(info, "uc://views/test");
    assertThat(after.currentVersion().versionId()).isEqualTo(3);
    assertThat(after.currentVersion()).isEqualTo(before.currentVersion());
    assertThat(after.history()).isEqualTo(before.history());
  }

  @Test
  void rejectsNativeComplexOutputsBeforeGeneratingPartialCompensation() {
    var nested =
        List.of(
            Types.ListType.ofOptional(2, Types.IntegerType.get()),
            Types.MapType.ofOptional(2, 3, Types.StringType.get(), Types.IntegerType.get()),
            Types.StructType.of(Types.NestedField.optional(2, "value", Types.IntegerType.get())));
    for (var type : nested) {
      var info =
          view(Map.of())
              .columns(
                  IcebergSchemaConverter.toColumnInfos(
                      new Schema(Types.NestedField.optional(1, "amount", type))));
      assertThatThrownBy(() -> NativeViewMetadata.from(info, "file:/views/"))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("Native complex view outputs")
          .hasMessageContaining("Unity Catalog");
    }
  }

  @Test
  void projectionRevisionPinsExactSqlAndSchema() {
    var metadata =
        NativeViewMetadata.from(
            view(Map.of("view.query.out.numCols", "1", "view.query.out.col.0", "id")),
            "uc://views/test");
    assertThat(metadata.currentVersionId()).isEqualTo(3);
    assertThat(ViewMetadataService.sparkSql(metadata.currentVersion()))
        .isEqualTo(
            "SELECT COALESCE(TRY_CAST(struct(*).`id` AS BIGINT), IF((struct(*).`id` IS NULL OR"
                + " (typeof(struct(*).`id`) = 'variant' AND TRY_CAST(struct(*).`id` AS STRING) IS"
                + " NULL)), NULL, RAISE_ERROR('Cannot cast native view output to BIGINT'))) AS"
                + " `id` FROM (\n"
                + "select cast(1 as bigint) as id\n\n"
                + ") AS view_source");
    assertThat(org.apache.iceberg.SchemaParser.toJson(metadata.schema()))
        .isEqualTo(
            "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"declared_id\","
                + "\"required\":false,\"type\":\"long\"}]}");
  }
}
