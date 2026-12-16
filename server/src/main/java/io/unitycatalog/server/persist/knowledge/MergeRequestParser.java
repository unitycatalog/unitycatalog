package io.unitycatalog.server.persist.knowledge;

import com.fasterxml.jackson.databind.JsonNode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AssetLinkCategory;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.service.knowledge.KnowledgeTimes;
import io.unitycatalog.server.utils.TextUtils;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

/** Parses and validates a snippets-only sync request. */
final class MergeRequestParser {
  private static final Set<String> REQUEST_FIELDS = Set.of("run_id", "items");
  private static final Set<String> ITEM_FIELDS =
      Set.of("external_id", "source_update_time", "snippet");
  private static final Set<String> SNIPPET_FIELDS =
      Set.of("display_name", "body", "synonyms", "asset_links");
  private static final Set<String> LINK_FIELDS =
      Set.of("category", "asset_type", "asset_scope_id", "asset_id");
  private static final int MAX_EXTERNAL_ID_LENGTH = 512;
  private static final int MAX_ENTRIES = 50;
  private static final int MAX_ENTRY_LENGTH = 200;
  private static final int MAX_URL_LENGTH = 2048;
  private static final int MAX_SCOPE_ID_LENGTH = 64;

  private MergeRequestParser() {}

  record MergeRequest(long runId, List<Item> items) {}

  record Item(
      String externalId, Date sourceUpdateTime, SnippetDraft snippet, BaseException failure) {
    boolean isKeyed() {
      return externalId != null;
    }
  }

  record SnippetDraft(
      String displayName, String body, List<String> synonyms, List<LinkDraft> links) {}

  record LinkDraft(
      AssetLinkCategory category,
      SnippetAssetType assetType,
      String assetId,
      String assetScopeId) {}

  static MergeRequest parse(JsonNode body, int maxItems) {
    if (body == null || !body.isObject()) {
      throw invalid("The merge request body must be a JSON object");
    }
    requireKnownFields(body, REQUEST_FIELDS, "The merge request");
    String run = optionalText(body, "run_id");
    long runId;
    try {
      runId = Long.parseLong(run);
    } catch (NumberFormatException e) {
      throw invalid("run_id must be a string holding an integer");
    }
    JsonNode items = body.get("items");
    if (items == null || !items.isArray()) throw invalid("items is required, as an array");
    if (items.size() > maxItems) throw invalid("A merge accepts at most " + maxItems + " items");
    Set<String> ids = new HashSet<>();
    List<Item> result = new ArrayList<>();
    for (int i = 0; i < items.size(); i++) {
      JsonNode item = items.get(i);
      String path = "items[" + i + "]";
      if (!item.isObject()) throw invalid(path + " must be an object");
      requireKnownFields(item, ITEM_FIELDS, path);
      JsonNode snippet = item.get("snippet");
      if (snippet != null && snippet.isObject()) {
        requireKnownFields(snippet, SNIPPET_FIELDS, path + ".snippet");
        JsonNode links = snippet.get("asset_links");
        if (links != null && links.isArray()) {
          for (JsonNode link : links) {
            if (link.isObject()) {
              requireKnownFields(link, LINK_FIELDS, path + ".snippet.asset_links");
            }
          }
        }
      }
      JsonNode externalId = item.get("external_id");
      String id = externalId != null && externalId.isTextual() ? externalId.textValue() : null;
      if (id != null && !ids.add(id)) throw invalid("Duplicate external_id: " + id);
      if (id == null || id.isEmpty() || TextUtils.utf16CodeUnitCount(id) > MAX_EXTERNAL_ID_LENGTH) {
        result.add(new Item(null, null, null, invalid("external_id must be 1 to 512 characters")));
        continue;
      }
      try {
        result.add(new Item(id, optionalTime(item, "source_update_time"), snippet(item), null));
      } catch (BaseException e) {
        result.add(new Item(id, null, null, e));
      }
    }
    return new MergeRequest(runId, result);
  }

  private static SnippetDraft snippet(JsonNode item) {
    JsonNode content = item.get("snippet");
    if (content == null || !content.isObject()) throw invalid("snippet must be an object");
    String displayName = PageRepository.displayName(optionalText(content, "display_name"));
    String body = optionalText(content, "body");
    if (body != null && body.getBytes(StandardCharsets.UTF_8).length > 32768) {
      throw invalid("body must be at most 32 KiB in UTF-8");
    }
    List<String> synonyms = normalizeSynonyms(texts(content, "synonyms"));
    JsonNode values = content.get("asset_links");
    if (values != null && !values.isNull() && !values.isArray()) {
      throw invalid("asset_links must be an array");
    }
    if (values != null && values.size() > MAX_ENTRIES) {
      throw invalid("asset_links must have at most 50 links");
    }
    List<LinkDraft> links = new ArrayList<>();
    if (values != null && values.isArray()) {
      for (JsonNode value : values) {
        links.add(link(value));
      }
    }
    return new SnippetDraft(displayName, body, List.copyOf(synonyms), List.copyOf(links));
  }

  private static LinkDraft link(JsonNode link) {
    if (!link.isObject()) throw invalid("asset_link must be an object");
    AssetLinkCategory category = requiredEnum(link, "category", AssetLinkCategory::fromValue);
    if (category != AssetLinkCategory.SOURCE && category != AssetLinkCategory.RELATED_ASSETS) {
      throw invalid("Invalid snippet link category: " + category.getValue());
    }
    SnippetAssetType type = requiredEnum(link, "asset_type", SnippetAssetType::fromValue);
    String id = optionalText(link, "asset_id");
    if (id == null || id.isEmpty()) throw invalid("asset_id is required");
    if (type == SnippetAssetType.EXTERNAL_URL) {
      checkUrl(id);
    } else {
      checkAssetReference(id, "asset_id");
    }
    String scope = optionalText(link, "asset_scope_id");
    if (scope != null && TextUtils.utf16CodeUnitCount(scope) > MAX_SCOPE_ID_LENGTH) {
      throw invalid("asset_scope_id is too long");
    }
    return new LinkDraft(category, type, id, scope);
  }

  static List<String> normalizeSynonyms(List<String> values) {
    if (values == null) return List.of();
    if (values.size() > MAX_ENTRIES) throw invalid("synonyms must have at most 50 entries");
    TreeSet<String> synonyms = new TreeSet<>();
    for (String synonym : values) {
      if (synonym == null) throw invalid("synonyms must each be 1 to 200 characters");
      String trimmed = synonym.trim();
      if (trimmed.isEmpty() || TextUtils.utf16CodeUnitCount(trimmed) > MAX_ENTRY_LENGTH) {
        throw invalid("synonyms must each be 1 to 200 characters");
      }
      synonyms.add(trimmed);
    }
    return List.copyOf(synonyms);
  }

  static void checkUrl(String url) {
    boolean isValid = false;
    if (TextUtils.utf16CodeUnitCount(url) <= MAX_URL_LENGTH) {
      try {
        URI uri = new URI(url);
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        isValid = (scheme.equals("http") || scheme.equals("https")) && uri.getHost() != null;
      } catch (URISyntaxException e) {
        // Reported below.
      }
    }
    if (!isValid) {
      throw invalid(
          "An ASSET_TYPE_EXTERNAL_URL link's asset_id must be an absolute http or https URL of"
              + " at most 2048 characters");
    }
  }

  /** A Unity Catalog asset is named by its three-part name or its UUID. */
  static void checkAssetReference(String reference, String path) {
    String[] parts = reference.split("\\.", -1);
    boolean isName = parts.length == 3 && !List.of(parts).contains("");
    if (!isName && AssetResolver.uuid(reference).isEmpty()) {
      throw invalid(path + " must be a three-part name or a UUID: " + reference);
    }
  }

  private static Date optionalTime(JsonNode node, String field) {
    String time = optionalText(node, field);
    if (time == null) {
      return null;
    }
    try {
      return KnowledgeTimes.parse(time);
    } catch (BaseException e) {
      throw invalid(field + " must be an RFC 3339 timestamp: " + time);
    }
  }

  private static <E> E requiredEnum(JsonNode node, String field, Function<String, E> fromValue) {
    String value = optionalText(node, field);
    if (value == null) {
      throw invalid(field + " is required");
    }
    try {
      return fromValue.apply(value);
    } catch (IllegalArgumentException e) {
      throw invalid(field + " has an unknown value: " + value);
    }
  }

  /** The strings of an optional array. */
  private static List<String> texts(JsonNode node, String field) {
    JsonNode array = node.get(field);
    if (array == null || array.isNull()) {
      return List.of();
    }
    if (!array.isArray()) {
      throw invalid(field + " must be an array of strings");
    }
    List<String> texts = new ArrayList<>();
    for (JsonNode element : array) {
      if (!element.isTextual()) {
        throw invalid(field + " must be an array of strings");
      }
      texts.add(element.textValue());
    }
    return texts;
  }

  private static String optionalText(JsonNode node, String field) {
    JsonNode value = node.get(field);
    if (value == null || value.isNull()) {
      return null;
    }
    if (!value.isTextual()) {
      throw invalid(field + " must be a string");
    }
    return value.textValue();
  }

  private static void requireKnownFields(JsonNode node, Set<String> fields, String path) {
    for (Iterator<String> names = node.fieldNames(); names.hasNext(); ) {
      String name = names.next();
      if (!fields.contains(name)) {
        throw invalid(path + " has a field a merge doesn't accept: \"" + name + "\"");
      }
    }
  }

  private static BaseException invalid(String message) {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, message);
  }
}
