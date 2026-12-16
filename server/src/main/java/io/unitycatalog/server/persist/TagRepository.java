package io.unitycatalog.server.persist;

import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ListTagAssignmentsResponse;
import io.unitycatalog.server.model.ListTagsResponse;
import io.unitycatalog.server.model.SecurableTagAssignment;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TagAssignment;
import io.unitycatalog.server.model.TagSource;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.TagDAO;
import io.unitycatalog.server.persist.utils.TagKeys;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.knowledge.KnowledgePageToken;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.TextUtils;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Assigns tags to catalogs, schemas, tables and functions, and answers the read-side questions the
 * knowledge layer builds on: the direct tags of one securable, assignments across securables, and
 * the keys used to compute domain membership. Domain membership includes keys assigned to an
 * enclosing schema or catalog; tag reads themselves return direct assignments only. Reverse lookup
 * joins live securables so rows left by an interrupted delete never surface.
 */
public class TagRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(TagRepository.class);
  static final int MAX_TAGS_PER_SECURABLE = 50;
  static final int DEFAULT_PAGE_SIZE = 100;
  static final int MAX_PAGE_SIZE = 1000;
  private static final String LIST_ASSIGNMENTS_OPERATION = "tags.list";

  /** Bounded retries for a PUT that loses an insert race to a concurrent PUT of the same key. */
  private static final int MAX_SET_TAG_ATTEMPTS = 3;

  // Large IN lists are split so no backend chokes on the number of parameters.
  private static final int IN_CHUNK_SIZE = 500;

  private static List<List<UUID>> chunks(Collection<UUID> ids) {
    List<UUID> list = new ArrayList<>(ids);
    List<List<UUID>> chunks = new ArrayList<>();
    for (int i = 0; i < list.size(); i += IN_CHUNK_SIZE) {
      chunks.add(list.subList(i, Math.min(i + IN_CHUNK_SIZE, list.size())));
    }
    return chunks;
  }

  private final SessionFactory sessionFactory;

  public TagRepository(SessionFactory sessionFactory) {
    this.sessionFactory = sessionFactory;
  }

  // -------------------------------------------------------------------------
  // Tag assignments
  // -------------------------------------------------------------------------

  /**
   * Assigns a tag to a securable, or replaces the value of the key's existing assignment.
   * Idempotent even under concurrency: a PUT that loses an insert race to another PUT of the same
   * key retries in a fresh transaction, where the re-read finds the winner's row and the PUT
   * becomes an update.
   */
  public TagAssignment setTag(
      SecurableType securableType, String fullName, String tagKey, String tagValue) {
    TagKeys.validate(tagKey);
    validateValue(tagValue);
    String errorMessage = "Failed to set tag " + tagKey + " on " + fullName;
    // A unique violation aborts the transaction on PostgreSQL and hides the winner's row behind
    // REPEATABLE READ on MySQL, so a lost insert race cannot be resolved in the same transaction:
    // it is retried in a fresh one, bounded, and a violation that survives the retries is a real
    // conflict (e.g. a key the database's collation treats as equal to an existing one) and maps
    // to 409.
    for (int attempt = 1; ; attempt++) {
      try {
        return execute(
            session -> setTagOnce(session, securableType, fullName, tagKey, tagValue),
            errorMessage);
      } catch (RuntimeException e) {
        if (!hasConstraintViolation(e)) {
          throw e;
        }
        if (attempt >= MAX_SET_TAG_ATTEMPTS) {
          throw new BaseException(
              ErrorCode.ALREADY_EXISTS, "Tag already exists: " + tagKey + " on " + fullName);
        }
      }
    }
  }

  /** One attempt of {@link #setTag}, in the caller's fresh transaction. */
  private TagAssignment setTagOnce(
      Session session,
      SecurableType securableType,
      String fullName,
      String tagKey,
      String tagValue) {
    Securable asset = resolveSecurable(session, securableType, fullName);
    String value = tagValue;
    TagDAO existing = findTag(session, asset.id(), tagKey);
    if (existing == null) {
      if (countTags(session, asset.id()) >= MAX_TAGS_PER_SECURABLE) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT,
            "Securable "
                + fullName
                + " already has "
                + MAX_TAGS_PER_SECURABLE
                + " tags; no more are allowed.");
      }
      session.persist(
          TagDAO.builder()
              .securableType(asset.type().getValue())
              .securableId(asset.id())
              .tagKey(tagKey)
              .tagValue(value)
              .source(TagDAO.SOURCE_MANUAL)
              .createTime(new Date())
              .build());
      // Write the pending row now, so a conflict surfaces here as a violation the caller can
      // retry, instead of at the commit.
      session.flush();
    } else {
      existing.setTagValue(value);
      session.merge(existing);
    }
    LOGGER.info("Set tag {} on {}", tagKey, fullName);
    return new TagAssignment().tagKey(tagKey).tagValue(value).source(TagSource.MANUAL);
  }

  /**
   * Removes the tag assignment. Idempotent: an absent key, and a tag the asset only inherits, are
   * no-ops.
   */
  public void deleteTag(SecurableType securableType, String fullName, String tagKey) {
    TagKeys.validate(tagKey);
    execute(
        session -> {
          Securable asset = resolveSecurable(session, securableType, fullName);
          TagDAO dao = findTag(session, asset.id(), tagKey);
          if (dao != null) {
            session.remove(dao);
            LOGGER.info("Deleted tag {} from {}", tagKey, fullName);
          }
          return null;
        },
        "Failed to delete tag " + tagKey + " from " + fullName);
  }

  /** Returns only the tags assigned directly to the securable. */
  public ListTagsResponse listTags(SecurableType securableType, String fullName) {
    return executeReadOnly(
        session -> {
          Securable asset = resolveSecurable(session, securableType, fullName);
          List<TagAssignment> tags = new ArrayList<>(directTags(session, asset.id()));
          tags.sort(Comparator.comparing(TagAssignment::getTagKey));
          return new ListTagsResponse().tags(tags);
        },
        "Failed to list tags of " + fullName);
  }

  /**
   * Finds tag assignments across securables. The request needs a {@code tagKey}, or a {@code
   * catalogName} or {@code schemaName} scope. Rows whose securable no longer exists are never
   * returned: every lookup inner-joins the live securable tables.
   */
  public ListTagAssignmentsResponse listAssignments(
      String tagKey,
      String tagValue,
      SecurableType securableType,
      String catalogName,
      String schemaName,
      Integer maxResults,
      String pageToken,
      KnowledgeReadFilter readFilter) {
    if (tagKey == null && catalogName == null && schemaName == null) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Either tag_key, or a catalog_name or schema_name scope, is required.");
    }
    if (maxResults != null && maxResults < 0) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "max_results must not be negative.");
    }
    int pageSize =
        maxResults == null || maxResults == 0
            ? DEFAULT_PAGE_SIZE
            : Math.min(maxResults, MAX_PAGE_SIZE);
    // A schema scope is a full name: catalog.schema.
    String scopeCatalog = catalogName;
    String scopeSchema = null;
    if (schemaName != null) {
      String[] parts =
          ValidationUtils.splitFullName(schemaName, 2, "Invalid schema full name: " + schemaName);
      scopeCatalog = parts[0];
      scopeSchema = parts[1];
    }
    Scope scope = new Scope(scopeCatalog, scopeSchema);
    String tokenScope = listScope(tagKey, tagValue, securableType, catalogName, schemaName);
    String cursor = decodeCursor(pageToken, tokenScope);
    return executeReadOnly(
        session -> {
          List<SecurableTagAssignment> rows = new ArrayList<>();
          for (SecurableType type :
              List.of(
                  SecurableType.CATALOG,
                  SecurableType.SCHEMA,
                  SecurableType.TABLE,
                  SecurableType.FUNCTION)) {
            if (securableType != null && securableType != type) {
              continue;
            }
            rows.addAll(directAssignments(session, type, tagKey, tagValue, scope));
          }
          // Rows the caller can't read are dropped before paging, so a page is never short.
          Set<KnowledgeReadFilter.Securable> readable =
              readFilter.readableSecurables(
                  session, rows.stream().map(TagRepository::securableOf).toList());
          rows.removeIf(row -> !readable.contains(securableOf(row)));
          rows.sort(
              Comparator.comparing(SecurableTagAssignment::getFullName)
                  .thenComparing(SecurableTagAssignment::getTagKey));
          List<SecurableTagAssignment> page = new ArrayList<>();
          String nextPageToken = null;
          for (SecurableTagAssignment row : rows) {
            if (cursor != null
                && position(row.getFullName(), row.getTagKey()).compareTo(cursor) <= 0) {
              continue;
            }
            if (page.size() == pageSize) {
              SecurableTagAssignment last = page.get(page.size() - 1);
              nextPageToken =
                  KnowledgePageToken.encode(
                      tokenScope, List.of(last.getFullName(), last.getTagKey()));
              break;
            }
            page.add(row);
          }
          return new ListTagAssignmentsResponse().assignments(page).nextPageToken(nextPageToken);
        },
        "Failed to list tag assignments");
  }

  private static KnowledgeReadFilter.Securable securableOf(SecurableTagAssignment row) {
    return new KnowledgeReadFilter.Securable(row.getSecurableType(), row.getFullName());
  }

  /** Deletes every tag assigned to the securable, in the caller's transaction. */
  public void deleteForSecurable(Session session, UUID securableId) {
    session
        .createMutationQuery("delete from TagDAO where securableId = :id")
        .setParameter("id", securableId)
        .executeUpdate();
  }

  // -------------------------------------------------------------------------
  // Domain membership keys, including catalog and schema ancestors.
  // -------------------------------------------------------------------------

  /** Returns each live asset's direct and ancestor tag keys inside the caller's transaction. */
  public Map<UUID, Set<String>> effectiveTagKeys(Session session, Collection<UUID> assetIds) {
    Map<UUID, Set<String>> result = new HashMap<>();
    if (assetIds.isEmpty()) {
      return result;
    }
    assetIds.forEach(id -> result.put(id, new HashSet<>()));
    Map<UUID, UUID> schemaOfAsset = new HashMap<>();
    Set<UUID> catalogIds = new HashSet<>();
    for (List<UUID> chunk : chunks(assetIds)) {
      session
          .createQuery("from SchemaInfoDAO where id in :ids", SchemaInfoDAO.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(schema -> schemaOfAsset.put(schema.getId(), schema.getId()));
      catalogIds.addAll(
          session
              .createQuery("select id from CatalogInfoDAO where id in :ids", UUID.class)
              .setParameter("ids", chunk)
              .list());
      session
          .createQuery("from TableInfoDAO where id in :ids", TableInfoDAO.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(table -> schemaOfAsset.put(table.getId(), table.getSchemaId()));
      session
          .createQuery("from FunctionInfoDAO where id in :ids", FunctionInfoDAO.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(function -> schemaOfAsset.put(function.getId(), function.getSchemaId()));
    }
    Map<UUID, UUID> catalogOfSchema = new HashMap<>();
    for (List<UUID> chunk : chunks(new HashSet<>(schemaOfAsset.values()))) {
      session
          .createQuery("from SchemaInfoDAO where id in :ids", SchemaInfoDAO.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(schema -> catalogOfSchema.put(schema.getId(), schema.getCatalogId()));
    }
    Set<UUID> securableIds = new HashSet<>(schemaOfAsset.keySet());
    securableIds.addAll(catalogOfSchema.keySet());
    securableIds.addAll(schemaOfAsset.values());
    securableIds.addAll(catalogOfSchema.values());
    securableIds.addAll(catalogIds);
    // tag key -> securable id holding it
    Map<String, Set<UUID>> assignments = new HashMap<>();
    for (List<UUID> chunk : chunks(securableIds)) {
      session
          .createQuery("from TagDAO where securableId in :ids", TagDAO.class)
          .setParameter("ids", chunk)
          .list()
          .stream()
          .forEach(
              tag ->
                  assignments
                      .computeIfAbsent(tag.getTagKey(), k -> new HashSet<>())
                      .add(tag.getSecurableId()));
    }
    for (UUID id : assetIds) {
      Set<String> keys = result.get(id);
      UUID schemaId = schemaOfAsset.get(id);
      UUID catalogId = schemaId == null ? null : catalogOfSchema.get(schemaId);
      for (String key : assignments.keySet()) {
        Set<UUID> holders = assignments.get(key);
        if (holders.contains(id)
            || (schemaId != null && holders.contains(schemaId))
            || (catalogId != null && holders.contains(catalogId))) {
          keys.add(key);
        }
      }
    }
    return result;
  }

  /**
   * The tables and functions carrying any of the keys directly or on their schema or catalog. Call
   * inside a transaction.
   */
  public Set<UUID> assetsWithEffectiveTag(Session session, Collection<String> tagKeys) {
    Set<UUID> result = new HashSet<>();
    Set<String> keys = new HashSet<>(tagKeys);
    if (keys.isEmpty()) {
      return result;
    }
    for (String key : keys) {
      session
          .createQuery(
              "select t.securableId from TagDAO t, TableInfoDAO tb"
                  + " where t.securableId = tb.id and t.tagKey = :key",
              UUID.class)
          .setParameter("key", key)
          .list()
          .forEach(result::add);
      session
          .createQuery(
              "select t.securableId from TagDAO t, FunctionInfoDAO f"
                  + " where t.securableId = f.id and t.tagKey = :key",
              UUID.class)
          .setParameter("key", key)
          .list()
          .forEach(result::add);
    }
    // Ancestors holding the key: their descendants inherit it.
    Set<UUID> catalogs = new HashSet<>();
    Set<UUID> schemas = new HashSet<>();
    for (String key : keys) {
      session
          .createQuery(
              "select c.id from CatalogInfoDAO c, TagDAO t"
                  + " where t.securableId = c.id and t.securableType = :type and t.tagKey = :key",
              UUID.class)
          .setParameter("type", SecurableType.CATALOG.getValue())
          .setParameter("key", key)
          .list()
          .forEach(catalogs::add);
      session
          .createQuery(
              "select s.id from SchemaInfoDAO s, TagDAO t"
                  + " where t.securableId = s.id and t.securableType = :type and t.tagKey = :key",
              UUID.class)
          .setParameter("type", SecurableType.SCHEMA.getValue())
          .setParameter("key", key)
          .list()
          .forEach(schemas::add);
    }
    for (List<UUID> chunk : chunks(catalogs)) {
      session
          .createQuery("select s.id from SchemaInfoDAO s where s.catalogId in :ids", UUID.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(schemas::add);
    }
    for (List<UUID> chunk : chunks(schemas)) {
      session
          .createQuery("select t.id from TableInfoDAO t where t.schemaId in :ids", UUID.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(result::add);
      session
          .createQuery("select f.id from FunctionInfoDAO f where f.schemaId in :ids", UUID.class)
          .setParameter("ids", chunk)
          .list()
          .forEach(result::add);
    }
    return result;
  }

  // -------------------------------------------------------------------------
  // Internals
  // -------------------------------------------------------------------------

  /** The named parameter that {@link #assetCarriesTag} binds the domain tag key to. */
  public static final String TAG_KEY_PARAM = "tagKey";

  /**
   * An HQL predicate for domain membership by the key bound to {@link #TAG_KEY_PARAM}. It checks
   * catalog, schema, table and function assignments, including each asset's ancestors. The caller
   * supplies {@code assetId} as an expression in its own query.
   */
  public static String assetCarriesTag(String assetId) {
    String param = ":" + TAG_KEY_PARAM;
    String holders = "select t.securableId from TagDAO t where t.tagKey = " + param;
    String schemasWithTag =
        "select sc.id from SchemaInfoDAO sc where sc.id in ("
            + holders
            + ") or sc.catalogId in ("
            + holders
            + ")";
    return "(exists (select c.id from CatalogInfoDAO c where c.id = "
        + assetId
        + " and c.id in ("
        + holders
        + ")) or exists (select sc.id from SchemaInfoDAO sc where sc.id = "
        + assetId
        + " and sc.id in ("
        + schemasWithTag
        + ")) or exists (select tb.id from TableInfoDAO tb where tb.id = "
        + assetId
        + " and (tb.id in ("
        + holders
        + ") or tb.schemaId in ("
        + schemasWithTag
        + "))) or exists (select f.id from FunctionInfoDAO f where f.id = "
        + assetId
        + " and (f.id in ("
        + holders
        + ") or f.schemaId in ("
        + schemasWithTag
        + "))))";
  }

  /** A securable that can carry tags, with the coordinates its reads need. */
  private record Securable(
      SecurableType type,
      UUID id,
      String fullName,
      UUID schemaId,
      UUID catalogId,
      String catalogName) {}

  private Securable resolveSecurable(Session session, SecurableType type, String fullName) {
    switch (type) {
      case CATALOG -> {
        CatalogInfoDAO catalog = catalogDAO(session, fullName);
        return new Securable(type, catalog.getId(), fullName, null, catalog.getId(), fullName);
      }
      case SCHEMA -> {
        String[] parts = splitFullName(fullName, "schema", 2);
        CatalogInfoDAO catalog = catalogDAO(session, parts[0]);
        SchemaInfoDAO schema = schemaDAO(session, catalog.getId(), parts[1], fullName);
        return new Securable(
            type, schema.getId(), fullName, schema.getId(), catalog.getId(), parts[0]);
      }
      case TABLE -> {
        String[] parts = splitFullName(fullName, "table", 3);
        CatalogInfoDAO catalog = catalogDAO(session, parts[0]);
        SchemaInfoDAO schema = schemaDAO(session, catalog.getId(), parts[1], fullName);
        TableInfoDAO table =
            session
                .createQuery(
                    "from TableInfoDAO where schemaId = :schemaId and name = :name",
                    TableInfoDAO.class)
                .setParameter("schemaId", schema.getId())
                .setParameter("name", parts[2])
                .uniqueResult();
        if (table == null) {
          throw notFound("Table not found: " + fullName);
        }
        return new Securable(
            type, table.getId(), fullName, schema.getId(), catalog.getId(), parts[0]);
      }
      case FUNCTION -> {
        String[] parts = splitFullName(fullName, "function", 3);
        CatalogInfoDAO catalog = catalogDAO(session, parts[0]);
        SchemaInfoDAO schema = schemaDAO(session, catalog.getId(), parts[1], fullName);
        FunctionInfoDAO function =
            session
                .createQuery(
                    "from FunctionInfoDAO where schemaId = :schemaId and name = :name",
                    FunctionInfoDAO.class)
                .setParameter("schemaId", schema.getId())
                .setParameter("name", parts[2])
                .uniqueResult();
        if (function == null) {
          throw notFound("Function not found: " + fullName);
        }
        return new Securable(
            type, function.getId(), fullName, schema.getId(), catalog.getId(), parts[0]);
      }
      default ->
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT,
              "Tags are not supported on " + type.getValue() + " securables.");
    }
  }

  private CatalogInfoDAO catalogDAO(Session session, String name) {
    CatalogInfoDAO catalog =
        session
            .createQuery("from CatalogInfoDAO where name = :name", CatalogInfoDAO.class)
            .setParameter("name", name)
            .uniqueResult();
    if (catalog == null) {
      throw notFound("Catalog not found: " + name);
    }
    return catalog;
  }

  private SchemaInfoDAO schemaDAO(Session session, UUID catalogId, String name, String fullName) {
    SchemaInfoDAO schema =
        session
            .createQuery(
                "from SchemaInfoDAO where catalogId = :catalogId and name = :name",
                SchemaInfoDAO.class)
            .setParameter("catalogId", catalogId)
            .setParameter("name", name)
            .uniqueResult();
    if (schema == null) {
      throw notFound("Schema not found: " + fullName);
    }
    return schema;
  }

  private static String[] splitFullName(String fullName, String kind, int parts) {
    return ValidationUtils.splitFullName(
        fullName, parts, "Invalid " + kind + " full name: " + fullName);
  }

  private TagDAO findTag(Session session, UUID securableId, String tagKey) {
    return session
        .createQuery(
            "from TagDAO where securableId = :securableId and tagKey = :tagKey", TagDAO.class)
        .setParameter("securableId", securableId)
        .setParameter("tagKey", tagKey)
        .uniqueResult();
  }

  private List<TagDAO> findTags(Session session, UUID securableId) {
    return session
        .createQuery("from TagDAO where securableId = :securableId", TagDAO.class)
        .setParameter("securableId", securableId)
        .list();
  }

  private long countTags(Session session, UUID securableId) {
    return session
        .createQuery("select count(*) from TagDAO where securableId = :securableId", Long.class)
        .setParameter("securableId", securableId)
        .uniqueResult();
  }

  private List<TagAssignment> directTags(Session session, UUID securableId) {
    return findTags(session, securableId).stream()
        .map(TagRepository::toAssignment)
        .collect(Collectors.toList());
  }

  private static TagAssignment toAssignment(TagDAO dao) {
    return new TagAssignment()
        .tagKey(dao.getTagKey())
        .tagValue(dao.getTagValue())
        .source(TagSource.MANUAL);
  }

  // -------------------------------------------------------------------------
  // Reverse lookup
  // -------------------------------------------------------------------------

  /** The catalog and schema a lookup is scoped to, either of which may be absent. */
  private record Scope(String catalogName, String schemaName) {}

  private List<SecurableTagAssignment> directAssignments(
      Session session, SecurableType type, String tagKey, String tagValue, Scope scope) {
    // A schema scope holds no catalogs.
    if (type == SecurableType.CATALOG && scope.schemaName() != null) {
      return List.of();
    }
    StringBuilder hql = new StringBuilder();
    Map<String, Object> params = new HashMap<>();
    switch (type) {
      case CATALOG -> {
        hql.append("select t, c.name from TagDAO t, CatalogInfoDAO c")
            .append(" where t.securableId = c.id and t.securableType = :type");
      }
      case SCHEMA -> {
        hql.append("select t, c.name, s.name from TagDAO t, SchemaInfoDAO s, CatalogInfoDAO c")
            .append(
                " where t.securableId = s.id and s.catalogId = c.id and t.securableType = :type");
      }
      case TABLE -> {
        hql.append(
            "select t, c.name, s.name, tb.name from TagDAO t, TableInfoDAO tb,"
                + " SchemaInfoDAO s, CatalogInfoDAO c"
                + " where t.securableId = tb.id and tb.schemaId = s.id and s.catalogId = c.id"
                + " and t.securableType = :type");
      }
      case FUNCTION -> {
        hql.append(
            "select t, c.name, s.name, f.name from TagDAO t, FunctionInfoDAO f,"
                + " SchemaInfoDAO s, CatalogInfoDAO c"
                + " where t.securableId = f.id and f.schemaId = s.id and s.catalogId = c.id"
                + " and t.securableType = :type");
      }
      default -> {
        return List.of();
      }
    }
    params.put("type", type.getValue());
    if (tagKey != null) {
      hql.append(" and t.tagKey = :tagKey");
      params.put("tagKey", tagKey);
    }
    if (tagValue != null) {
      hql.append(" and t.tagValue = :tagValue");
      params.put("tagValue", tagValue);
    }
    if (scope.catalogName() != null) {
      hql.append(" and c.name = :catalogName");
      params.put("catalogName", scope.catalogName());
    }
    if (scope.schemaName() != null) {
      hql.append(" and s.name = :schemaName");
      params.put("schemaName", scope.schemaName());
    }
    Query<Object[]> query = session.createQuery(hql.toString(), Object[].class);
    params.forEach(query::setParameter);
    List<SecurableTagAssignment> rows = new ArrayList<>();
    for (Object[] result : query.list()) {
      TagDAO tag = (TagDAO) result[0];
      StringBuilder fullName = new StringBuilder();
      for (int i = 1; i < result.length; i++) {
        if (i > 1) {
          fullName.append('.');
        }
        fullName.append(result[i]);
      }
      rows.add(
          new SecurableTagAssignment()
              .securableType(type)
              .fullName(fullName.toString())
              .tagKey(tag.getTagKey())
              .tagValue(tag.getTagValue())
              .source(TagSource.MANUAL));
    }
    return rows;
  }

  private static String position(String fullName, String tagKey) {
    return fullName + "\u0000" + tagKey;
  }

  /**
   * The scope a reverse-lookup page token is bound to: the caller and every filter of the request
   * except the page size, so a token resumes only the list it was issued for.
   */
  private static String listScope(
      String tagKey,
      String tagValue,
      SecurableType securableType,
      String catalogName,
      String schemaName) {
    return KnowledgePageToken.scope(
        String.valueOf(IdentityUtils.findPrincipalEmailAddress()),
        LIST_ASSIGNMENTS_OPERATION,
        optionalPart(tagKey),
        optionalPart(tagValue),
        optionalPart(securableType == null ? null : securableType.getValue()),
        optionalPart(catalogName),
        optionalPart(schemaName));
  }

  /** Distinguishes an absent filter from one whose value is the text "null". */
  private static String optionalPart(String value) {
    return value == null ? "-" : "+" + value;
  }

  /** The (full name, tag key) position a page token resumes after, or null for no token. */
  private static String decodeCursor(String pageToken, String scope) {
    if (pageToken == null) {
      return null;
    }
    List<String> position = KnowledgePageToken.decode(pageToken, scope);
    if (position.size() != 2) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token");
    }
    return position(position.get(0), position.get(1));
  }

  // -------------------------------------------------------------------------
  // Transaction plumbing
  // -------------------------------------------------------------------------

  private <R> R execute(TransactionManager.DatabaseOperation<R> operation, String errorMessage) {
    return TransactionManager.executeWithTransaction(
        sessionFactory, operation, errorMessage, /* readOnly= */ false);
  }

  private <R> R executeReadOnly(
      TransactionManager.DatabaseOperation<R> operation, String errorMessage) {
    return TransactionManager.executeWithTransaction(
        sessionFactory, operation, errorMessage, /* readOnly= */ true);
  }

  private static void validateValue(String tagValue) {
    if (tagValue != null && TextUtils.utf16CodeUnitCount(tagValue) > 256) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Tag value is too long: it must have at most 256 characters.");
    }
  }

  private static boolean hasConstraintViolation(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof ConstraintViolationException) {
        return true;
      }
    }
    return false;
  }

  private static BaseException notFound(String message) {
    return new BaseException(ErrorCode.NOT_FOUND, message);
  }
}
