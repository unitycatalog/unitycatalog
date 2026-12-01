package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.IcebergViewTestUtils.nativeRequest;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertIcebergApiException;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.spark.utils.OptionsUtil;
import java.util.List;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Compares native schema compensation with the SQL exposed to an Iceberg Spark reader. */
public class NativeViewCompensationIntegrationTest extends BaseSparkIntegrationTest {
  @Override
  protected boolean isIcebergCatalog(String catalog) {
    return true;
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.ICEBERG_VIEW_ENABLED.getKey(), "true");
  }

  private SparkSession nativeSession() {
    var reader = session.newSession();
    String catalog = "spark.sql.catalog." + CATALOG_NAME;
    reader.conf().set(catalog, UCSingleCatalog.class.getName());
    reader.conf().set(catalog + "." + OptionsUtil.URI, serverConfig.getServerUrl());
    reader.conf().set(catalog + "." + OptionsUtil.TOKEN, serverConfig.getAuthToken());
    reader.conf().set(catalog + "." + OptionsUtil.WAREHOUSE, CATALOG_NAME);
    return reader;
  }

  @Test
  public void scalarCompensationPreservesValuesNullsAndFailuresIndependentlyOfReaderAnsi()
      throws Exception {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    var nativeReader = nativeSession();
    var api = new TablesApi(createApiClient(serverConfig));
    session.conf().set("spark.sql.timestampType", "TIMESTAMP_NTZ");
    nativeReader.conf().set("spark.sql.timestampType", "TIMESTAMP_NTZ");
    // Declared DDL, JSON type, UC type, valid source, invalid source, native error.
    String[][] cases = {
      {"int", "integer", "INT", "1L", "2147483648L", "CAST_OVERFLOW"},
      {"bigint", "long", "LONG", "1", "9223372036854775808BD", "CAST_OVERFLOW"},
      {"int", "integer", "INT", "parse_json('null')", "parse_json('{}')", "INVALID_VARIANT_CAST"},
      {"string", "string", "STRING", "parse_json('null')", "", ""},
      {"string", "string", "STRING", "named_struct('value', 1)", "", ""},
      {
        "decimal(10,2)",
        "decimal(10,2)",
        "DECIMAL",
        "parse_json('null')",
        "parse_json('[]')",
        "INVALID_VARIANT_CAST"
      },
      {"decimal(10,2)", "decimal(10,2)", "DECIMAL", "INTERVAL '1' DAY", "", ""},
      {"boolean", "boolean", "BOOLEAN", "TRUE", "", ""},
      {"string", "string", "STRING", "'value'", "", ""},
      {"binary", "binary", "BINARY", "X'01'", "", ""},
      {"double", "double", "DOUBLE", "1F", "", ""},
      {"timestamp", "timestamp", "TIMESTAMP", "TIMESTAMP_LTZ '2021-01-01 12:00:00'", "", ""},
      {
        "timestamp_ntz",
        "timestamp_ntz",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_NTZ '2021-01-01 12:00:00'",
        "",
        ""
      },
      {"variant", "variant", "VARIANT", "parse_json('1')", "", ""},
      {"float", "float", "FLOAT", "CAST(1.5 AS DOUBLE)", "'invalid'", "CAST_INVALID_INPUT"},
      {
        "decimal(10,2)",
        "decimal(10,2)",
        "DECIMAL",
        "CAST(1.235 AS DECIMAL(12,3))",
        "999999999.99BD",
        "NUMERIC_VALUE_OUT_OF_RANGE"
      },
      {
        "decimal(10,2)",
        "decimal(10,2)",
        "DECIMAL",
        "CAST('NaN' AS DOUBLE)",
        "'NaN'",
        "CAST_INVALID_INPUT"
      },
      {"decimal(10,2)", "decimal(10,2)", "DECIMAL", "CAST('Infinity' AS FLOAT)", "", ""},
      {"decimal(10,2)", "decimal(10,2)", "DECIMAL", "CAST('-Infinity' AS DOUBLE)", "", ""},
      {
        "date",
        "date",
        "DATE",
        "TIMESTAMP_NTZ '2021-01-01 12:00:00'",
        "'invalid'",
        "CAST_INVALID_INPUT"
      }
    };
    int i = 0;
    for (var value : cases) {
      for (String expression : List.of(value[3], "CAST(NULL AS " + value[0] + ")", value[4])) {
        if (expression.isEmpty()) continue;
        String name = "scalar_" + i++;
        String fullName = CATALOG_NAME + "." + SCHEMA_NAME + "." + name;
        var column =
            new ColumnInfo()
                .name("amount")
                .position(0)
                .nullable(true)
                .typeName(ColumnTypeName.valueOf(value[2]))
                .typeText(value[0])
                .typeJson(
                    "{\"name\":\"amount\",\"type\":\""
                        + value[1]
                        + "\",\"nullable\":true,\"metadata\":{}}");
        if (value[2].equals("DECIMAL")) column.typePrecision(10).typeScale(2);
        api.createTable(
            nativeRequest(CATALOG_NAME, SCHEMA_NAME, name, "SELECT " + expression + " AS amount")
                .columns(List.of(column)));
        try {
          for (String ansi : List.of("true", "false")) {
            session.conf().set("spark.sql.ansi.enabled", ansi);
            nativeReader.conf().set("spark.sql.ansi.enabled", ansi);
            String query = "SELECT * FROM " + fullName;
            if (expression.equals(value[4])) {
              assertThatThrownBy(() -> session.sql(query).collectAsList())
                  .hasStackTraceContaining("Cannot cast native view output");
              assertThatThrownBy(() -> nativeReader.sql(query).collectAsList())
                  .hasStackTraceContaining(value[5]);
            } else {
              var expected = nativeReader.sql(query);
              var actual = session.sql(query);
              assertThat(actual.schema().apply(0).dataType())
                  .isEqualTo(expected.schema().apply(0).dataType());
              var expectedRows = expected.collectAsList();
              assertThat(actual.collectAsList()).containsExactlyElementsOf(expectedRows);
            }
          }
        } finally {
          api.deleteTable(fullName);
        }
      }
    }
  }

  @Test
  public void nativeComplexOutputsRemainReadableThroughUcAndReturnActionableIrcErrors()
      throws Exception {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    var nativeReader = nativeSession();
    var api = new TablesApi(createApiClient(serverConfig));
    var client = new IcebergRestClient(serverConfig);
    DataType[] types = {
      DataTypes.createArrayType(DataTypes.IntegerType, false),
      DataTypes.createMapType(DataTypes.StringType, DataTypes.IntegerType, false),
      new StructType().add("value", DataTypes.IntegerType, false)
    };
    ColumnTypeName[] typeNames = {ColumnTypeName.ARRAY, ColumnTypeName.MAP, ColumnTypeName.STRUCT};
    var expressions = List.of("array(1)", "map('key', 1)", "named_struct('value', 1)");
    for (int i = 0; i < types.length; i++) {
      String name = "complex_" + i;
      String fullName = CATALOG_NAME + "." + SCHEMA_NAME + "." + name;
      String query = "SELECT " + expressions.get(i) + " AS amount";
      var field = new StructField("amount", types[i], true, Metadata.empty());
      var columns =
          List.of(
              new ColumnInfo()
                  .name("amount")
                  .position(0)
                  .nullable(true)
                  .typeName(typeNames[i])
                  .typeText(types[i].catalogString())
                  .typeJson(UCColumnConversions.toStructFieldJson(field)));
      api.createTable(nativeRequest(CATALOG_NAME, SCHEMA_NAME, name, query).columns(columns));
      try {
        assertThat(nativeReader.sql("SELECT * FROM " + fullName).collectAsList())
            .containsExactlyElementsOf(nativeReader.sql(query).collectAsList());
        assertIcebergApiException(
            () -> client.loadView(CATALOG_NAME, SCHEMA_NAME, name),
            400,
            "Native complex view outputs");
        var stored = api.getTable(fullName, true, false, false).getColumns().get(0);
        assertThat(UCColumnConversions.parseColumnJson(stored.getTypeJson()).dataType())
            .isEqualTo(types[i]);
      } finally {
        api.deleteTable(fullName);
      }
    }
  }
}
