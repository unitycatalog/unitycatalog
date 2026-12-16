package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.SyncRun;
import io.unitycatalog.client.model.SyncRunState;
import io.unitycatalog.server.utils.TestUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Run counts are visible while merging and survive a refused finish. */
class SyncRunLiveCountsTest extends SnippetTestBase {
  @Test
  @SneakyThrows
  void latest_run_counts_follow_merges_and_survive_fail_safe() {
    List<ObjectNode> initial = new ArrayList<>();
    for (int i = 0; i < 16; i++) initial.add(item("id-" + i, "Original " + i));
    initial.get(2).put("source_update_time", "2026-11-30T17:00:00Z");
    merge(1, initial.toArray(ObjectNode[]::new));
    SyncRun first = sourcesApi.getKnowledgeSource(sourceId.toString()).getLatestRun();
    assertThat(first.getState()).isEqualTo(SyncRunState.RUNNING);
    assertThat(first.getCreatedCount()).isEqualTo(16);
    sourcesApi.finishSyncRun(sourceId.toString(), "1", false);
    assertThat(sourcesApi.startSyncRun(sourceId.toString()).getRunId()).isEqualTo("2");

    ObjectNode older = item("id-2", "Older").put("source_update_time", "2026-11-29T17:00:00Z");
    ObjectNode invalid = item("bad", "Invalid");
    snippetOf(invalid).put("display_name", "");
    var outcomes =
        merge(
            2,
            item("id-0", "Original 0"),
            item("id-1", "Changed"),
            older,
            item("new", "New"),
            invalid);
    assertThat(outcomes)
        .extracting(result -> result.getOutcome())
        .containsExactly(
            MergeOutcome.UNCHANGED,
            MergeOutcome.REPLACED,
            MergeOutcome.STALE,
            MergeOutcome.CREATED,
            MergeOutcome.FAILED);
    assertThat(merge(2, item("id-0", "Original 0")).get(0).getOutcome())
        .isEqualTo(MergeOutcome.UNCHANGED);
    assertCounts(
        sourcesApi.getKnowledgeSource(sourceId.toString()).getLatestRun(), SyncRunState.RUNNING);

    var response =
        TestUtils.sendRaw(
            serverConfig,
            "POST",
            "/api/2.1/unity-catalog/knowledge/sources/" + sourceId + "/runs/2/finish",
            Optional.empty());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
    assertThat(MAPPER.readTree(response.body()).path("error_code").asText())
        .isEqualTo("FAILED_PRECONDITION");
    assertCounts(
        sourcesApi.getKnowledgeSource(sourceId.toString()).getLatestRun(),
        SyncRunState.FAILED_SAFE);
  }

  private static void assertCounts(SyncRun run, SyncRunState state) {
    assertThat(run.getState()).isEqualTo(state);
    assertThat(run.getCreatedCount()).isEqualTo(1);
    assertThat(run.getReplacedCount()).isEqualTo(1);
    assertThat(run.getUnchangedCount()).isEqualTo(1);
    assertThat(run.getFailedCount()).isEqualTo(1);
    assertThat(run.getDroppedCount()).isZero();
  }
}
