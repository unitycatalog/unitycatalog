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
    if (groups == Set("delete_column", "add_column") &&
      isAtomicReplaceColumns(changes, tableColumnNames)) {
      return
    }
    throw new UnsupportedOperationException(
      "UCSingleCatalog.alterTable does not support combining multiple TableChange groups in a " +
        "single call because they cannot be applied atomically")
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

  /**
   * True when Delta applies these column drops and adds in one commit, as it does for REPLACE
   * COLUMNS: its safe replace setting is on and every top-level column of the table is dropped.
   */
  private def isAtomicReplaceColumns(
      changes: Array[TableChange],
      tableColumnNames: => Array[String]): Boolean = {
    val safeReplaceEnabled = SparkSession.getActiveSession.forall(
      _.sessionState.conf.getConfString(ReplaceColumnsSafeKey, "true").toBoolean)
    val deleted = changes.collect {
      case d: TableChange.DeleteColumn if d.fieldNames().length == 1 => d.fieldNames().head
    }.toSet
    safeReplaceEnabled && tableColumnNames.forall(deleted.contains)
  }
}
