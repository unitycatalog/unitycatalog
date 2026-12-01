package io.unitycatalog.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.ViewCreationContext;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.V1Table;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

public class UCViewMetadataTest {
  private CatalogTable load(TableInfo row) throws Exception {
    var fixture = new UCProxyTestFixture().build("reader");
    when(fixture.mockTablesApi.getTable(eq("reader.schema.v"), eq(true), eq(true), eq(false)))
        .thenReturn(row);
    return ((V1Table) fixture.proxy.loadTable(Identifier.of(new String[] {"schema"}, "v")))
        .catalogTable();
  }

  private TableInfo view() {
    return view(null);
  }

  private TableInfo view(ViewCreationContext context) {
    return new TableInfo(context)
        .name("v")
        .catalogName("reader")
        .schemaName("schema")
        .tableType(TableType.VIEW)
        .createdAt(1L)
        .viewDefinition("select 1 as value")
        .columns(List.of())
        .properties(Map.of());
  }

  @Test
  public void nestedSchemaAttributesComeFromJson() throws Exception {
    var nested =
        new StructType()
            .add(
                new StructField(
                    "required",
                    DataTypes.IntegerType,
                    false,
                    new MetadataBuilder().putString("comment", "nested comment").build()))
            .add("items", DataTypes.createArrayType(DataTypes.LongType, false), true)
            .add(
                "labels",
                DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType, false),
                true);
    var field = new StructField("payload", nested, true, Metadata.empty());
    var row =
        view()
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("payload")
                        .nullable(true)
                        .typeText(
                            "struct<required:int,items:array<bigint>,labels:map<string,bigint>>")
                        .typeJson(UCColumnConversions.toStructFieldJson(field))));
    assertThat(load(row).schema().apply("payload").dataType()).isEqualTo(nested);
  }

  @Test
  public void oldServerPropertiesDoNotSelectRelativeContextAndZeroCountIsPreserved()
      throws Exception {
    var row = view().properties(Map.of("view.iceberg.defaultNamespace", "archive"));
    var table = load(row);
    assertThat(table.properties().apply("view.catalogAndNamespace.part.0")).isEqualTo("reader");
    assertThat(table.properties().apply("view.catalogAndNamespace.part.1")).isEqualTo("schema");
    row.properties(Map.of("view.catalogAndNamespace.numParts", "0"));
    table = load(row);
    assertThat(table.properties().apply("view.catalogAndNamespace.numParts")).isEqualTo("0");
    assertThat(table.properties().contains("view.catalogAndNamespace.part.0")).isFalse();
  }

  @Test
  public void serverContextUsesTheReaderRegistration() throws Exception {
    var row = view(new ViewCreationContext().defaultNamespace(List.of("source")));
    var table = load(row);
    assertThat(table.properties().apply("view.catalogAndNamespace.part.0")).isEqualTo("reader");
    assertThat(table.properties().apply("view.catalogAndNamespace.part.1")).isEqualTo("source");
  }
}
