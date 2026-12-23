/*
 * Copyright (2026) The Unity Catalog Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.unitycatalog.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{TableCatalog, TableChange}

/**
 * Keeps one `alterTable` call all-or-nothing. The Delta catalog commits each group of changes on
 * its own (properties, location, added columns, and so on), so a group that fails would leave the
 * groups before it applied. The one mixed call Delta commits at once is REPLACE COLUMNS: it drops
 * every top-level column and adds the new ones.
 */
private[spark] object AlterTableAtomicity {

  private val ReplaceColumnsSafeKey = "spark.databricks.delta.alter.replaceColumns.safe.enabled"

  /**
   * Rejects changes that Delta would apply in more than one commit.
   *
   * @param changes the changes of one `alterTable` call
   * @param tableColumnNames the table's top-level column names, read only for a column replace
   * @throws UnsupportedOperationException when the changes mix groups
   */
  def validateAtomicTableChanges(
      changes: Array[TableChange],
      tableColumnNames: => Array[String]): Unit = {
    if (changes.length <= 1) return
    val groups = changes.map(changeGroup).toSet
    if (groups.size == 1) return
    val isDropAndAdd = groups == Set("delete_column", "add_column")
    val replaceHint =
      if (!isDropAndAdd) {
        ""
      } else if (!isReplaceColumnsSafeEnabled) {
        s" For REPLACE COLUMNS, set $ReplaceColumnsSafeKey=true."
      } else if (dropsAllTopLevelColumns(changes, tableColumnNames)) {
        return
      } else {
        " REPLACE COLUMNS is applied in one commit only when every top-level column is dropped."
      }
    val kinds = changes.map(changeKindName).distinct.mkString(", ")
    throw new UnsupportedOperationException(
      s"Cannot apply $kinds in one ALTER TABLE: Delta commits each kind of change separately, " +
        "so a failure could leave the table partly changed. " +
        s"Apply each kind in its own ALTER TABLE.$replaceHint")
  }

  private def changeKindName(change: TableChange): String = change match {
    case sp: TableChange.SetProperty if sp.property() == TableCatalog.PROP_LOCATION =>
      "SetProperty(location)"
    case other => other.getClass.getSimpleName
  }

  private def changeGroup(change: TableChange): Any = change match {
    // AddColumn and DeleteColumn are also ColumnChanges, so they are matched first.
    case _: TableChange.AddColumn => "add_column"
    case _: TableChange.DeleteColumn => "delete_column"
    case sp: TableChange.SetProperty if sp.property() == TableCatalog.PROP_LOCATION =>
      "set_location"
    case _: TableChange.SetProperty => "set_property"
    case _: TableChange.RemoveProperty => "remove_property"
    case _: TableChange.ColumnChange => "column_change"
    // Delta commits any other change on its own, so each one is a group of its own.
    case _ => new Object
  }

  private def isReplaceColumnsSafeEnabled: Boolean =
    SparkSession.getActiveSession
      .orElse(SparkSession.getDefaultSession)
      .exists(_.sessionState.conf.getConfString(ReplaceColumnsSafeKey, "true").toBoolean)

  /**
   * True when every top-level column of the table is dropped, which is what Delta requires to
   * apply REPLACE COLUMNS in one commit when safe replace is enabled.
   */
  private def dropsAllTopLevelColumns(
      changes: Array[TableChange],
      tableColumnNames: => Array[String]): Boolean = {
    val deleted = changes.collect {
      case d: TableChange.DeleteColumn if d.fieldNames().length == 1 => d.fieldNames().head
    }.toSet
    deleted.nonEmpty && tableColumnNames.forall(deleted.contains)
  }
}
