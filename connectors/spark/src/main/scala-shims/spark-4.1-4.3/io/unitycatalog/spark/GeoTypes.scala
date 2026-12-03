package io.unitycatalog.spark

import io.unitycatalog.client.model.ColumnTypeName
import org.apache.spark.sql.types.{DataType, GeographyType, GeometryType}

/** Maps Spark's geometry and geography types (Spark 4.1+) to Unity Catalog's. */
private[spark] object GeoTypes {
  def typeName(dataType: DataType): Option[ColumnTypeName] = dataType match {
    case _: GeometryType => Some(ColumnTypeName.GEOMETRY)
    case _: GeographyType => Some(ColumnTypeName.GEOGRAPHY)
    case _ => None
  }
}
