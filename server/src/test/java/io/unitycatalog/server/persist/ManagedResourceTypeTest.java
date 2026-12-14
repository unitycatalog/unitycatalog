package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.persist.dao.TableInfoDAO;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Registered-table cleanup follows the persisted adoption marker, independent of directory shape.
 */
class ManagedResourceTypeTest {
  @Test
  void tableKindUsesRegistrationBoundary() {
    UUID id = UUID.randomUUID();
    for (String path : List.of("file:///root/tables/" + id, "file:///root/custom")) {
      TableInfoDAO table =
          TableInfoDAO.builder()
              .id(id)
              .type("MANAGED")
              .dataSourceFormat("ICEBERG")
              .url(path)
              .build();
      assertThat(ManagedResourceType.forTable(table)).isEqualTo(ManagedResourceType.TABLE);
      table.setRegistrationStorageRoot("file:///root");
      assertThat(ManagedResourceType.forTable(table))
          .isEqualTo(ManagedResourceType.REGISTERED_TABLE);
    }
  }
}
