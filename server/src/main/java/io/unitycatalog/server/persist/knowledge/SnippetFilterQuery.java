package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.TagRepository;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;

/**
 * The restriction a knowledge search puts on snippets: the snippets that are served and that a
 * filter keeps, as a predicate over {@code SnippetDAO s}. Filter values are bound as parameters; UC
 * names match case-insensitively, as they do in Unity Catalog. Resolving a domain needs the
 * session, so the restriction is built inside the caller's transaction.
 */
final class SnippetFilterQuery {
  private static final String FALSE = "1 = 0";
  private static final String SERVED =
      "exists (select 1 from SyncKeyDAO k where k.recordId = s.id and k.sourceId = s.sourceId)"
          + " and not exists (select 1 from SnippetAssetLinkDAO l where l.snippetId = s.id"
          + " and l.assetType = 'ASSET_TYPE_UC_TABLE' and l.assetUuid is not null"
          + " and not exists (select 1 from TableInfoDAO ti where"
          + " ti.id = l.assetUuid))";

  /** The predicate, and the values of its named parameters. */
  record Restriction(String where, Map<String, Object> params) {}

  private SnippetFilterQuery() {}

  /**
   * Restricts to served snippets that the filter keeps; the filter's fields are already parsed. A
   * domain that doesn't exist keeps no snippets.
   */
  static Restriction of(Session session, DomainRepository domains, Map<String, String> filter) {
    StringBuilder where = new StringBuilder(SERVED);
    Map<String, Object> params = new HashMap<>();
    filter.forEach(
        (field, value) ->
            where.append(" and ").append(clause(session, domains, field, value, params)));
    return new Restriction(where.toString(), params);
  }

  /**
   * A snippet that links an asset carrying the domain's tag key. It is the same predicate the
   * snippet list uses, so search and list agree on membership. The predicate names {@link
   * TagRepository#TAG_KEY_PARAM} as a parameter, so the caller must bind that parameter to the
   * domain's tag key.
   */
  static String linksCarryingTag() {
    return "exists (select l.id from SnippetAssetLinkDAO l where l.snippetId = s.id and "
        + TagRepository.assetCarriesTag("l.assetUuid")
        + ")";
  }

  private static String clause(
      Session session,
      DomainRepository domains,
      String field,
      String value,
      Map<String, Object> params) {
    if (field.equals("domain")) {
      return domainClause(session, domains, value, params);
    }
    return switch (field) {
      case "catalog" -> assetClause("lower(c.name) = :catalog", value, "catalog", params);
      case "schema" ->
          assetClause("lower(concat(c.name, '.', sc.name)) = :schema", value, "schema", params);
      case "table" ->
          entityClause(
              "TableInfoDAO ti",
              "ti",
              "lower(concat(c.name, '.', sc.name, '.', ti.name)) = :table",
              value,
              "table",
              params);
      case "source" -> sourceClause(value, params);
      default -> throw new IllegalArgumentException("Unknown filter field: " + field);
    };
  }

  /** A UC name filter: the snippet links a table in the matching catalog or schema. */
  private static String assetClause(
      String condition, String value, String name, Map<String, Object> params) {
    params.put(name, value.toLowerCase(Locale.ROOT));
    return "(" + linkedAsset("TableInfoDAO ti", "ti", condition) + ")";
  }

  /** A filter on one kind of asset, matched by its full name. */
  private static String entityClause(
      String entity,
      String alias,
      String condition,
      String value,
      String name,
      Map<String, Object> params) {
    params.put(name, value.toLowerCase(Locale.ROOT));
    return linkedAsset(entity, alias, condition);
  }

  /** A snippet linking an asset of the given entity that satisfies the condition. */
  private static String linkedAsset(String entity, String alias, String condition) {
    return "exists (select 1 from SnippetAssetLinkDAO l, "
        + entity
        + ", SchemaInfoDAO sc, CatalogInfoDAO c where l.snippetId = s.id and l.assetUuid = "
        + alias
        + ".id and "
        + alias
        + ".schemaId = sc.id and sc.catalogId = c.id and "
        + condition
        + ")";
  }

  /** The snippets in a domain; a name of no domain keeps none. */
  private static String domainClause(
      Session session, DomainRepository domains, String value, Map<String, Object> params) {
    Optional<String> tagKey =
        DomainRepository.domainIdOrEmpty(value).flatMap(id -> domains.tagKey(session, id));
    if (tagKey.isEmpty()) return FALSE;
    params.put(TagRepository.TAG_KEY_PARAM, tagKey.get());
    return linksCarryingTag();
  }

  /** The source is written {@code sources/<uuid>}; anything else names no source. */
  static Optional<UUID> sourceIdOrEmpty(String value) {
    String prefix = "sources/";
    return value.startsWith(prefix)
        ? AssetResolver.uuid(value.substring(prefix.length()))
        : Optional.empty();
  }

  private static String sourceClause(String value, Map<String, Object> params) {
    Optional<UUID> id = sourceIdOrEmpty(value);
    if (id.isEmpty()) return FALSE;
    params.put("source", id.get());
    return "s.sourceId = :source";
  }
}
