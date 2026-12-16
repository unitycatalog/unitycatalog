package io.unitycatalog.server.persist.knowledge;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.model.AssetLinkCategory;
import io.unitycatalog.server.model.Snippet;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.service.knowledge.CanonicalJson;
import io.unitycatalog.server.service.knowledge.KnowledgeTimes;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.hibernate.Session;

/**
 * Reads and writes snippet rows, their content hash and their API model. The hash uses table UUIDs;
 * reads render each table's current name.
 */
final class SnippetRows {
  static final ObjectMapper MAPPER = new ObjectMapper();
  static final String RECORD_TYPE = "SNIPPET";
  static final String NAME_PREFIX = "snippets/";
  static final Comparator<SnippetAssetLinkDAO> LINK_ORDER =
      Comparator.comparing(SnippetAssetLinkDAO::getCategory)
          .thenComparing(SnippetAssetLinkDAO::getAssetType)
          .thenComparing(SnippetRows::assetId);
  private static final TypeReference<List<String>> STRINGS = new TypeReference<>() {};

  private SnippetRows() {}

  static String name(UUID snippetId) {
    return NAME_PREFIX + snippetId;
  }

  /** The JSON column for a list, null when it is empty, so an empty list is stored as absent. */
  static String writeList(List<String> values) {
    return values.isEmpty() ? null : write(MAPPER.valueToTree(values));
  }

  static List<String> readList(String json) {
    try {
      return json == null ? List.of() : MAPPER.readValue(json, STRINGS);
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException(e);
    }
  }

  static String write(JsonNode node) {
    try {
      return node == null ? null : MAPPER.writeValueAsString(node);
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The links of each snippet in {@code snippetIds}, one query, each list in stored order. */
  static Map<UUID, List<SnippetAssetLinkDAO>> linksByIds(Session session, List<UUID> snippetIds) {
    Map<UUID, List<SnippetAssetLinkDAO>> bySnippet = new HashMap<>();
    if (snippetIds.isEmpty()) {
      return bySnippet;
    }
    session
        .createSelectionQuery(
            "from SnippetAssetLinkDAO where snippetId in :ids order by snippetId, position",
            SnippetAssetLinkDAO.class)
        .setParameter("ids", snippetIds)
        .getResultList()
        .forEach(
            link ->
                bySnippet.computeIfAbsent(link.getSnippetId(), id -> new ArrayList<>()).add(link));
    return bySnippet;
  }

  /** Hashes canonical content, with links ordered by category, type and UUID or URL. */
  static String contentHash(SnippetDAO snippet, List<SnippetAssetLinkDAO> links) {
    ObjectNode content = MAPPER.createObjectNode();
    content.put("display_name", snippet.getDisplayName());
    if (snippet.getBody() != null && !snippet.getBody().isEmpty()) {
      content.put("body", snippet.getBody());
    }
    List<String> synonyms = readList(snippet.getSynonymsJson());
    if (!synonyms.isEmpty()) content.set("synonyms", MAPPER.valueToTree(synonyms));
    if (!links.isEmpty()) {
      ArrayNode linkArray = content.putArray("asset_links");
      links.stream().sorted(LINK_ORDER).map(SnippetRows::linkContent).forEach(linkArray::add);
    }
    return CanonicalJson.sha256Hex(content);
  }

  /** The normalized link fields included in the content hash. */
  static ObjectNode linkContent(SnippetAssetLinkDAO link) {
    ObjectNode node =
        MAPPER
            .createObjectNode()
            .put("category", link.getCategory())
            .put("asset_type", link.getAssetType())
            .put("asset_id", assetId(link));
    node.put("asset_scope_id", link.getAssetScopeId());
    return node;
  }

  /** Renders linked tables by current name and includes their computed domains. */
  static Snippet toSnippet(
      SnippetDAO snippet,
      List<SnippetAssetLinkDAO> links,
      Map<UUID, String> names,
      List<String> domains) {
    return new Snippet()
        .name(name(snippet.getId()))
        .displayName(snippet.getDisplayName())
        .body(snippet.getBody())
        .synonyms(readList(snippet.getSynonymsJson()))
        .assetLinks(links.stream().map(link -> toLink(link, names)).toList())
        .domains(domains)
        .source("sources/" + snippet.getSourceId())
        .externalId(snippet.getExternalId())
        .sourceUpdateTime(
            snippet.getSourceUpdateTime() == null
                ? null
                : KnowledgeTimes.format(snippet.getSourceUpdateTime()))
        .contentHash(snippet.getContentHash())
        .createTime(KnowledgeTimes.format(snippet.getCreateTime()));
  }

  private static SnippetAssetLink toLink(SnippetAssetLinkDAO link, Map<UUID, String> names) {
    return new SnippetAssetLink()
        .category(AssetLinkCategory.fromValue(link.getCategory()))
        .assetType(SnippetAssetType.fromValue(link.getAssetType()))
        .assetScopeId(link.getAssetScopeId())
        .assetId(link.getAssetUuid() != null ? names.get(link.getAssetUuid()) : link.getAssetUrl());
  }

  /** A Unity Catalog asset's UUID, or an external asset's URL. */
  static String assetId(SnippetAssetLinkDAO link) {
    return link.getAssetUuid() != null ? link.getAssetUuid().toString() : link.getAssetUrl();
  }
}
