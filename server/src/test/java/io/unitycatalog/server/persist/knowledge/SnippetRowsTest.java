package io.unitycatalog.server.persist.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class SnippetRowsTest {
  @Test
  void content_hash_uses_uuid_scopes_and_canonical_link_order() {
    String scope = "00000000-0000-0000-0000-000000000001";
    UUID table = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    SnippetDAO snippet =
        SnippetDAO.builder()
            .displayName("Café")
            .body("Revenue\nTotal")
            .synonymsJson("[\"Sales\"]")
            .build();
    SnippetAssetLinkDAO tableLink =
        SnippetAssetLinkDAO.builder()
            .category("RELATED_ASSETS")
            .assetType("ASSET_TYPE_UC_TABLE")
            .assetScopeId(scope)
            .assetUuid(table)
            .build();
    SnippetAssetLinkDAO urlLink =
        SnippetAssetLinkDAO.builder()
            .category("SOURCE")
            .assetType("ASSET_TYPE_EXTERNAL_URL")
            .assetScopeId(scope)
            .assetUrl("https://example.org/doc")
            .build();
    String expected = "c6fbff41c605a8af566d2ba641f1eb9a305b8a406e711a29d1f14e17e5004c2d";
    assertThat(SnippetRows.contentHash(snippet, List.of(tableLink, urlLink))).isEqualTo(expected);
    assertThat(SnippetRows.contentHash(snippet, List.of(urlLink, tableLink))).isEqualTo(expected);
  }

  @Test
  void absent_and_empty_optional_fields_share_the_same_hash() {
    SnippetDAO absent = SnippetDAO.builder().displayName("Metric").build();
    SnippetDAO empty =
        SnippetDAO.builder().displayName("Metric").body("").synonymsJson("[]").build();
    String expected = "ae9a5166d60bdf9307faff96b89cf5c3e5abe9eab5fd43880ef3605714dc0720";
    assertThat(SnippetRows.contentHash(absent, List.of())).isEqualTo(expected);
    assertThat(SnippetRows.contentHash(empty, List.of())).isEqualTo(expected);
    assertThat(SnippetRows.contentHash(absent, List.of()))
        .isEqualTo(SnippetRows.contentHash(empty, List.of()));
  }
}
