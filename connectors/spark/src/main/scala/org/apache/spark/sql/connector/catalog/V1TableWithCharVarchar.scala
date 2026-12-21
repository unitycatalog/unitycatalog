package org.apache.spark.sql.connector.catalog

import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.types.StructType

/**
 * A [[V1Table]] whose [[CatalogTable]] holds CHAR and VARCHAR columns the way Spark's session
 * catalog returns them: as STRING, with the declared type in the column metadata. Spark's data
 * sources expect that form, and its CSV reader fails on any other. `schema` keeps the declared
 * types, for example for DESCRIBE TABLE.
 */
private class V1TableWithCharVarchar(table: CatalogTable)
  extends V1Table(
    table.copy(schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(table.schema))) {
  override lazy val schema: StructType = table.schema
}

object V1TableWithCharVarchar {
  def apply(table: CatalogTable): Table = new V1TableWithCharVarchar(table)
}
