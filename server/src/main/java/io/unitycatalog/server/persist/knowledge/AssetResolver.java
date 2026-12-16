package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;

/**
 * Resolves the Unity Catalog assets that snippets link, in batches: one query per asset type, never
 * one per link. A table is any row of the tables table, so views and metric views resolve as tables
 * too.
 */
public class AssetResolver {
  private static final Map<SnippetAssetType, String> ENTITIES =
      Map.of(SnippetAssetType.UC_TABLE, "TableInfoDAO");
  private static final String SELECT =
      "select a.id, a.name, s.id, s.name, c.id, c.name from %s a, SchemaInfoDAO s,"
          + " CatalogInfoDAO c where a.schemaId = s.id and s.catalogId = c.id and (%s)";

  /** A resolved asset, with its current three-part name. */
  public record ResolvedAsset(
      UUID id, String assetType, String fullName, UUID schemaId, UUID catalogId) {}

  /**
   * Resolves the links' asset_id values, each a UUID or a three-part name, which matches
   * case-insensitively; an exact-case match wins over others. Links of other types are ignored. The
   * result is keyed by asset_id alone, so resolve tables and functions in separate calls when one
   * asset_id could name both.
   *
   * @return the resolved assets keyed by the input asset_id; an asset that does not exist, or a
   *     name that matches several assets only case-insensitively, has no entry
   */
  public Map<String, ResolvedAsset> resolve(Session session, Collection<SnippetAssetLink> links) {
    Map<String, ResolvedAsset> resolved = new HashMap<>();
    ENTITIES.forEach(
        (type, entity) -> {
          List<String> refs =
              links.stream()
                  .filter(link -> link.getAssetType() == type)
                  .map(SnippetAssetLink::getAssetId)
                  .distinct()
                  .toList();
          if (!refs.isEmpty()) {
            resolveType(session, type.getValue(), entity, refs, resolved);
          }
        });
    return resolved;
  }

  /** Resolves function securables for tag read authorization, not knowledge links. */
  public Map<String, ResolvedAsset> resolveFunctions(Session session, Collection<String> names) {
    Map<String, ResolvedAsset> resolved = new HashMap<>();
    if (!names.isEmpty()) {
      resolveType(
          session,
          "ASSET_TYPE_UC_FUNCTION",
          "FunctionInfoDAO",
          names.stream().distinct().toList(),
          resolved);
    }
    return resolved;
  }

  /** Returns the current full names of linked tables that still exist. */
  public Map<UUID, String> fullNames(Session session, Collection<UUID> assetIds) {
    Map<UUID, String> names = new HashMap<>();
    if (assetIds.isEmpty()) {
      return names;
    }
    for (String entity : List.of("TableInfoDAO", "FunctionInfoDAO")) {
      for (Object[] row :
          session
              .createSelectionQuery(String.format(SELECT, entity, "a.id in :ids"), Object[].class)
              .setParameter("ids", assetIds)
              .getResultList()) {
        names.put((UUID) row[0], fullName(row));
      }
    }
    return names;
  }

  public Map<String, ResolvedAsset> resolveFunctions(Session session, List<String> refs) {
    Map<String, ResolvedAsset> result = new HashMap<>();
    if (!refs.isEmpty()) {
      resolveType(session, "ASSET_TYPE_UC_FUNCTION", "FunctionInfoDAO", refs, result);
    }
    return result;
  }

  private static void resolveType(
      Session session,
      String type,
      String entity,
      List<String> refs,
      Map<String, ResolvedAsset> resolved) {
    List<UUID> ids = new ArrayList<>();
    List<String> names = new ArrayList<>();
    for (String ref : refs) {
      uuid(ref).ifPresentOrElse(ids::add, () -> names.add(ref.toLowerCase(Locale.ROOT)));
    }
    List<String> conditions = new ArrayList<>();
    if (!ids.isEmpty()) {
      conditions.add("a.id in :ids");
    }
    if (!names.isEmpty()) {
      conditions.add("lower(concat(c.name, '.', s.name, '.', a.name)) in :names");
    }
    var query =
        session.createSelectionQuery(
            String.format(SELECT, entity, String.join(" or ", conditions)), Object[].class);
    if (!ids.isEmpty()) {
      query.setParameter("ids", ids);
    }
    if (!names.isEmpty()) {
      query.setParameter("names", names);
    }
    List<ResolvedAsset> rows =
        query.getResultList().stream()
            .map(
                row ->
                    new ResolvedAsset(
                        (UUID) row[0], type, fullName(row), (UUID) row[2], (UUID) row[4]))
            .toList();
    for (String ref : refs) {
      match(ref, rows).ifPresent(asset -> resolved.put(ref, asset));
    }
  }

  private static Optional<ResolvedAsset> match(String ref, List<ResolvedAsset> rows) {
    Optional<UUID> id = uuid(ref);
    if (id.isPresent()) {
      return rows.stream().filter(asset -> asset.id().equals(id.get())).findFirst();
    }
    List<ResolvedAsset> matches =
        rows.stream().filter(asset -> asset.fullName().equalsIgnoreCase(ref)).toList();
    return matches.stream()
        .filter(asset -> asset.fullName().equals(ref))
        .findFirst()
        .or(() -> matches.size() == 1 ? Optional.of(matches.get(0)) : Optional.empty());
  }

  private static String fullName(Object[] row) {
    return row[5] + "." + row[3] + "." + row[1];
  }

  /** The UUID an asset_id holds, if it holds one rather than a name. */
  static Optional<UUID> uuid(String ref) {
    try {
      UUID id = UUID.fromString(ref);
      // UUID.fromString accepts shortened groups; only the canonical form is an id.
      return id.toString().equalsIgnoreCase(ref) ? Optional.of(id) : Optional.empty();
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }
}
