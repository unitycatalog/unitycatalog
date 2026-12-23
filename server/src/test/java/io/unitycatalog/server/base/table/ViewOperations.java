package io.unitycatalog.server.base.table;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.UpdateTable;

/** View updates, which the CLI's {@link TableOperations} does not offer. */
public interface ViewOperations {
  TableInfo updateTable(String tableFullName, UpdateTable updateTable) throws ApiException;
}
