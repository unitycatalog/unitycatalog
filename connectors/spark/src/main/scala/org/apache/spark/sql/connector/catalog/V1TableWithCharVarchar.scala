package org.apache.spark.sql.connector.catalog

import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.types.{CharType, StringType, StructType, VarcharType}

/**
 * A [[V1Table]] whose [[CatalogTable]] holds CHAR and VARCHAR columns the way Spark's session
 * catalog returns them: as STRING, with the declared type in the column metadata. Spark's data
 * sources expect that form, and its CSV reader fails on any other. `schema` keeps the declared
 * types, for example for DESCRIBE TABLE.
 *
 * With `spark.sql.preserveCharVarcharTypeInfo` on, Spark keeps the declared types here, which its
 * readers accept for data columns. Partition columns still become STRING: Spark takes their values
 * from the directory names of a table whose partitions the catalog does not track, and cannot turn
 * those into CHAR or VARCHAR.
 *
 * This relies on `V1Table.columns()` being the default `Table.columns()`, which is built from
 * `schema`, as it is in Spark 4.0 to 4.3. If a later Spark builds the columns from the catalog
 * table instead, DESCRIBE would show STRING for these columns.
 */
private class V1TableWithCharVarchar(table: CatalogTable)
  extends V1Table(table.copy(schema = V1TableWithCharVarchar.readerSchema(table))) {
  override lazy val schema: StructType = table.schema
}

object V1TableWithCharVarchar {
  def apply(table: CatalogTable): Table = new V1TableWithCharVarchar(table)

  private def readerSchema(table: CatalogTable): StructType =
    StructType(CharVarcharUtils.replaceCharVarcharWithStringInSchema(table.schema).map { field =>
      field.dataType match {
        case _: CharType | _: VarcharType if table.partitionColumnNames.contains(field.name) =>
          field.copy(dataType = StringType)
        case _ => field
      }
    })
}
