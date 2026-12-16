package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import java.util.List;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Regression coverage for snippet normalization and content identity. */
class SnippetNormalizationTest extends SnippetTestBase {
  @Test
  @SneakyThrows
  void normalized_synonyms_are_stable_across_resyncs() {
    ObjectNode first = bare("synonyms", "Metric");
    snippetOf(first).putArray("synonyms").add(" b  ").add("a").add(" a ").add("b");
    MergeResult created = merge(1, first).get(0);
    assertThat(created.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(snippetsApi.getSnippet(idOf(created.getName())).getSynonyms())
        .containsExactly("a", "b");

    ObjectNode reordered = bare("synonyms", "Metric");
    snippetOf(reordered).putArray("synonyms").add("b").add("  a").add("a ");
    MergeResult unchanged = merge(1, reordered).get(0);
    assertThat(unchanged.getOutcome()).isEqualTo(MergeOutcome.UNCHANGED);
    assertThat(unchanged.getName()).isEqualTo(created.getName());
    assertThat(unchanged.getContentHash()).isEqualTo(created.getContentHash());
  }

  @Test
  @SneakyThrows
  void synonym_input_limit_precedes_normalization() {
    ObjectNode atLimit = bare("at-limit", "At limit");
    var allowed = snippetOf(atLimit).putArray("synonyms");
    for (int i = 0; i < 50; i++) allowed.add(i % 2 == 0 ? " same " : "same");
    ObjectNode duplicates = bare("duplicates", "Duplicates");
    var duplicateValues = snippetOf(duplicates).putArray("synonyms");
    for (int i = 0; i < 51; i++) duplicateValues.add("same");
    ObjectNode tooMany = bare("many", "Too many");
    var distinctValues = snippetOf(tooMany).putArray("synonyms");
    for (int i = 0; i < 51; i++) distinctValues.add("name-" + i);
    ObjectNode longAfterTrim = bare("long", "Long");
    snippetOf(longAfterTrim).putArray("synonyms").add("x".repeat(201));
    ObjectNode emptyAfterTrim = bare("empty", "Empty");
    snippetOf(emptyAfterTrim).putArray("synonyms").add("   ");

    List<MergeResult> results =
        merge(1, atLimit, duplicates, tooMany, longAfterTrim, emptyAfterTrim);
    assertThat(results)
        .extracting(MergeResult::getOutcome)
        .containsExactly(
            MergeOutcome.CREATED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED);
    assertThat(snippetsApi.getSnippet(idOf(results.get(0).getName())).getSynonyms())
        .containsExactly("same");
    assertThat(results.subList(1, 5))
        .allSatisfy(result -> assertThat(result.getErrorCode()).isEqualTo("INVALID_ARGUMENT"));
  }

  @Test
  @SneakyThrows
  void absent_and_empty_content_hash_the_same_but_nonempty_body_replaces() {
    ObjectNode first = bare("body", "Metric");
    MergeResult created = merge(1, first).get(0);
    assertThat(created.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    ObjectNode empty = bare("body", "Metric");
    snippetOf(empty).put("body", "").putArray("synonyms");
    snippetOf(empty).putArray("asset_links");
    MergeResult unchanged = merge(1, empty).get(0);
    assertThat(unchanged.getOutcome()).isEqualTo(MergeOutcome.UNCHANGED);
    assertThat(unchanged.getName()).isEqualTo(created.getName());
    assertThat(unchanged.getContentHash()).isEqualTo(created.getContentHash());

    ObjectNode nonempty = bare("body", "Metric");
    snippetOf(nonempty).put("body", " ");
    MergeResult replaced = merge(1, nonempty).get(0);
    assertThat(replaced.getOutcome()).isEqualTo(MergeOutcome.REPLACED);
    assertThat(replaced.getContentHash()).isNotEqualTo(created.getContentHash());
  }

  @Test
  @SneakyThrows
  void display_name_is_trimmed_and_controls_fail_per_item() {
    ObjectNode trimmed = bare("trimmed", "  Revenue  ");
    ObjectNode atLimit = bare("limit", "  " + "x".repeat(200) + "  ");
    ObjectNode newline = bare("newline", "two\nlines");
    ObjectNode carriage = bare("carriage", "two\rlines");
    ObjectNode trailing = bare("trailing", "Revenue\n");
    ObjectNode control = bare("control", "x\u007fy");
    ObjectNode empty = bare("empty", "   ");
    ObjectNode tooLong = bare("long", " " + "x".repeat(201) + " ");
    List<MergeResult> results =
        merge(1, trimmed, atLimit, newline, carriage, trailing, control, empty, tooLong);
    assertThat(results)
        .extracting(MergeResult::getOutcome)
        .containsExactly(
            MergeOutcome.CREATED,
            MergeOutcome.CREATED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED);
    assertThat(snippetsApi.getSnippet(idOf(results.get(0).getName())).getDisplayName())
        .isEqualTo("Revenue");
    assertThat(snippetsApi.getSnippet(idOf(results.get(1).getName())).getDisplayName())
        .hasSize(200);
    assertThat(results.subList(2, results.size()))
        .allSatisfy(result -> assertThat(result.getErrorCode()).isEqualTo("INVALID_ARGUMENT"));
  }

  private static ObjectNode bare(String externalId, String displayName) {
    ObjectNode item = MAPPER.createObjectNode().put("external_id", externalId);
    item.putObject("snippet").put("display_name", displayName);
    return item;
  }
}
