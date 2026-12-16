package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.client.model.SnippetAssetLink;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Hash identity is stable when a linked table is renamed. */
class SnippetHashIntegrationTest extends SnippetTestBase {
  @Test
  @SneakyThrows
  void table_rename_keeps_hash_and_snippet_name() {
    MergeResult created = merge(1, item("revenue", "Revenue")).get(0);
    assertThat(created.getOutcome()).isEqualTo(MergeOutcome.CREATED);

    try (var session = openSession()) {
      var transaction = session.beginTransaction();
      session.find(TableInfoDAO.class, UUID.fromString(ordersId)).setName("orders_renamed");
      transaction.commit();
    }

    ObjectNode repeated = item("revenue", "Revenue");
    ((ObjectNode) linksOf(repeated).get(0)).put("asset_id", "kp.s.orders_renamed");
    MergeResult unchanged = merge(1, repeated).get(0);
    assertThat(unchanged.getOutcome()).isEqualTo(MergeOutcome.UNCHANGED);
    assertThat(unchanged.getName()).isEqualTo(created.getName());
    assertThat(unchanged.getContentHash()).isEqualTo(created.getContentHash());
    assertThat(snippetsApi.getSnippet(idOf(created.getName())).getAssetLinks())
        .extracting(SnippetAssetLink::getAssetId)
        .contains("kp.s.orders_renamed");
  }
}
