package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Checks that vocabulary individuals are distinct from classes and properties. */
public class KnowledgeTurtleVocabularyTest {
  @Test
  @SneakyThrows
  public void enumeration_individuals_do_not_collide_with_terms() {
    Path root = Path.of("").toAbsolutePath();
    while (root != null && !Files.isRegularFile(root.resolve("api/knowledge-vocabulary.ttl"))) {
      root = root.getParent();
    }
    assertThat(root).as("repository root").isNotNull();
    String vocabulary = Files.readString(root.resolve("api/knowledge-vocabulary.ttl"));
    Set<String> terms = names(vocabulary, "rdf:Property|rdfs:Class");
    Set<String> individuals =
        names(vocabulary, "uc:LinkCategory|uc:AssetType|uc:State|uc:PageType|uc:Cardinality");
    assertThat(individuals).doesNotContainAnyElementsOf(terms);
    assertThat(individuals)
        .containsExactlyInAnyOrder(
            "sourcelink",
            "relatedassets",
            "datamapping",
            "childof",
            "equivalentto",
            "replaces",
            "childrelationshipof",
            "equivalentrelationship",
            "uctable",
            "accountpage",
            "externalurl",
            "draftstate",
            "published",
            "manytoone",
            "onetomany",
            "onetoone",
            "manytomany",
            "defaultpage",
            "classpage",
            "propertypage",
            "relationshippage");
    assertThat(vocabulary)
        .doesNotContain(
            "uc:Snippet",
            "uc:KnowledgeSource",
            "uc:UcFunction",
            "uc:PageAsset",
            "uc:columns",
            "uc:keys",
            "uc:key ",
            "uc:initialState",
            "uc:origin");
  }

  @Test
  public void snippet_and_source_records_are_not_exported() {
    String snippet = "{\"snippet\":{\"name\":\"snippets/example\",\"display_name\":\"Secret\"}}";
    String source = "{\"source\":{\"name\":\"sources/example\",\"display_name\":\"Source\"}}";
    String turtle =
        new KnowledgeTurtle("urn:test:", Map.of()).render(List.of(snippet, source), null);
    assertThat(turtle)
        .doesNotContain("Secret", "Source", "uc:Snippet", "uc:KnowledgeSource")
        .endsWith("[] a uc:ExportPage .\n");
  }

  @Test
  public void invalid_base_is_a_server_error_if_validation_is_bypassed() {
    for (String base :
        List.of("https://catalog.example.org/missing", "urn:catalog:" + (char) 0xd800 + ":")) {
      assertThatThrownBy(() -> new KnowledgeTurtle(base, Map.of()))
          .isInstanceOf(io.unitycatalog.server.exception.BaseException.class)
          .satisfies(
              error ->
                  assertThat(
                          ((io.unitycatalog.server.exception.BaseException) error).getErrorCode())
                      .isEqualTo(io.unitycatalog.server.exception.ErrorCode.INTERNAL));
    }
  }

  @Test
  public void lone_surrogates_are_rejected_instead_of_corrupted() {
    for (String code : List.of("D800", "DC00")) {
      String line = "{\"page\":{\"name\":\"pages/example\",\"body\":\"" + "\\u" + code + "\"}}";
      assertThatThrownBy(
              () -> new KnowledgeTurtle("urn:test:", Map.of()).render(List.of(line), null))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Unicode");
    }
    String valid = "{\"page\":{\"name\":\"pages/example\",\"body\":\"😀\"}}";
    assertThat(new KnowledgeTurtle("urn:test:", Map.of()).render(List.of(valid), null))
        .contains("😀");
  }

  private static Set<String> names(String vocabulary, String types) {
    Matcher matcher =
        Pattern.compile("(?m)^uc:([A-Za-z][A-Za-z0-9]*) a (?:" + types + ")\\s*[.;]")
            .matcher(vocabulary);
    Set<String> result = new HashSet<>();
    while (matcher.find()) result.add(matcher.group(1).toLowerCase(Locale.ROOT));
    return result;
  }
}
