package io.unitycatalog.server.persist;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.EntityTagAssignment;
import io.unitycatalog.server.model.ListEntityTagAssignmentsResponse;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.EntityTagAssignmentDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.model.TagEntityType;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ValidationUtils;
import java.sql.Connection;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.SelectionQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stores tag assignments: at most one per key per entity, with the key and value rules and the
 * per-entity limits enforced on every write.
 *
 * <p>Each write locks the row of the securable that owns the assignment (the table, for a column's
 * tags) and runs at READ COMMITTED, so writes to one securable's tags take turns and each counts
 * the rows the previous one committed. That keeps the limits under concurrent writes. The unique
 * constraint on the table keeps one assignment per key even for a writer that skips the lock.
 *
 * <p>Keys compare exactly in Java. A MySQL database left at a case-insensitive collation (see
 * docs/server/deployment.md) treats keys that differ only in case as one key: creating the second
 * fails with INVALID_ARGUMENT instead of returning or changing the first.
 */
public class EntityTagAssignmentRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(EntityTagAssignmentRepository.class);

  private static final int MAX_TAGS_PER_ENTITY = 50;
  private static final int MAX_COLUMN_TAGS_PER_TABLE = 1000;
  private static final String FORBIDDEN_KEY_CHARACTERS = ".,-=/:";
  // An entity's assignments: its securable's id, its type, and its column name ("" if none).
  private static final String ENTITY_PREDICATE =
      "entityId = :entityId AND entityType = :entityType AND columnName = :columnName";

  private final Repositories repositories;
  private final SessionFactory sessionFactory;

  public EntityTagAssignmentRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  /**
   * The securable whose row a write locks, and what an assignment row of the entity stores: the
   * securable's id and, for a column, the column's name ({@code ""} otherwise).
   */
  private record TaggedEntity(
      TagEntityType type,
      String name,
      Class<? extends IdentifiableDAO> ownerClass,
      UUID ownerId,
      String ownerName,
      String columnName) {}

  /**
   * Assigns a tag to an entity. A null {@code tag_value} stores a key-only tag, whose value is
   * {@code ""}. The output-only fields of {@code assignment} are ignored.
   *
   * @throws BaseException INVALID_ARGUMENT for an unsupported entity type, a malformed name, a key
   *     or value that breaks the tag rules, or a limit the entity would exceed; NOT_FOUND if the
   *     entity does not exist; ALREADY_EXISTS if the entity already has an assignment with the key
   */
  public EntityTagAssignment createTagAssignment(EntityTagAssignment assignment) {
    TagEntityType type = TagEntityType.fromValue(assignment.getEntityType());
    String entityName =
        ValidationUtils.checkNotNull(assignment.getEntityName(), "entity_name is required.");
    String tagKey = validateTagKey(assignment.getTagKey());
    String tagValue = validateTagValue(assignment.getTagValue());
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TaggedEntity entity = lockedEntity(session, type, entityName);
          checkKeyIsFree(session, entity, tagKey);
          checkLimits(session, entity);
          EntityTagAssignmentDAO dao =
              EntityTagAssignmentDAO.builder()
                  .entityId(entity.ownerId())
                  .entityType(type.getValue())
                  .columnName(entity.columnName())
                  .tagKey(tagKey)
                  .tagValue(tagValue)
                  .updatedAt(new Date())
                  .updatedBy(callerId)
                  .build();
          session.persist(dao);
          LOGGER.info("Assigned tag '{}' to {}", tagKey, describe(entity));
          return dao.toEntityTagAssignment(type.getValue(), entityName);
        },
        "Failed to create tag assignment",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * @throws BaseException NOT_FOUND if the entity does not exist or has no assignment with the key
   */
  public EntityTagAssignment getTagAssignment(String entityType, String entityName, String tagKey) {
    TagEntityType type = TagEntityType.fromValue(entityType);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TaggedEntity entity = resolve(session, type, entityName);
          return findAssignmentOrThrow(session, entity, tagKey)
              .toEntityTagAssignment(type.getValue(), entityName);
        },
        "Failed to get tag assignment",
        /* readOnly= */ true);
  }

  /**
   * Replaces the value of an assignment; a null or {@code ""} value makes the tag key-only.
   *
   * @throws BaseException INVALID_ARGUMENT for a value that breaks the tag rules; NOT_FOUND if the
   *     entity does not exist or has no assignment with the key
   */
  public EntityTagAssignment updateTagValue(
      String entityType, String entityName, String tagKey, String tagValue) {
    TagEntityType type = TagEntityType.fromValue(entityType);
    String validValue = validateTagValue(tagValue);
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TaggedEntity entity = lockedEntity(session, type, entityName);
          EntityTagAssignmentDAO dao = findAssignmentOrThrow(session, entity, tagKey);
          dao.setTagValue(validValue);
          dao.setUpdatedAt(new Date());
          dao.setUpdatedBy(callerId);
          return dao.toEntityTagAssignment(type.getValue(), entityName);
        },
        "Failed to update tag assignment",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * @throws BaseException NOT_FOUND if the entity does not exist or has no assignment with the key
   */
  public void deleteTagAssignment(String entityType, String entityName, String tagKey) {
    TagEntityType type = TagEntityType.fromValue(entityType);
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TaggedEntity entity = lockedEntity(session, type, entityName);
          session.remove(findAssignmentOrThrow(session, entity, tagKey));
          LOGGER.info("Removed tag '{}' from {}", tagKey, describe(entity));
          return null;
        },
        "Failed to delete tag assignment",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Lists the assignments made directly on an entity, ordered by key. The page token is the last
   * key of the previous page.
   *
   * @throws BaseException INVALID_ARGUMENT if {@code maxResults} is negative; NOT_FOUND if the
   *     entity does not exist
   */
  public ListEntityTagAssignmentsResponse listTagAssignments(
      String entityType,
      String entityName,
      Optional<Integer> maxResults,
      Optional<String> pageToken) {
    TagEntityType type = TagEntityType.fromValue(entityType);
    if (maxResults.isPresent() && maxResults.get() < 0) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "maxResults must be greater than or equal to 0");
    }
    int pageSize = PagedListingHelper.getPageSize(maxResults);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TaggedEntity entity = resolve(session, type, entityName);
          SelectionQuery<EntityTagAssignmentDAO> query =
              session.createSelectionQuery(
                  "FROM EntityTagAssignmentDAO WHERE "
                      + ENTITY_PREDICATE
                      + (pageToken.isPresent() ? " AND tagKey > :pageToken" : "")
                      + " ORDER BY tagKey",
                  EntityTagAssignmentDAO.class);
          bindEntity(query, entity);
          pageToken.ifPresent(token -> query.setParameter("pageToken", token));
          List<EntityTagAssignmentDAO> page = query.setMaxResults(pageSize).getResultList();
          String nextPageToken =
              page.size() < pageSize ? null : page.get(page.size() - 1).getTagKey();
          return new ListEntityTagAssignmentsResponse()
              .tagAssignments(
                  page.stream()
                      .map(dao -> dao.toEntityTagAssignment(type.getValue(), entityName))
                      .toList())
              .nextPageToken(nextPageToken);
        },
        "Failed to list tag assignments",
        /* readOnly= */ true);
  }

  /**
   * @return {@code key}
   * @throws BaseException INVALID_ARGUMENT for a missing or empty key, or one that breaks the tag
   *     key rules
   */
  private static String validateTagKey(String key) {
    ValidationUtils.checkArgument(key != null && !key.isEmpty(), "tag_key is required.");
    validateTagText("Tag key", key);
    ValidationUtils.checkArgument(
        key.chars().noneMatch(c -> FORBIDDEN_KEY_CHARACTERS.indexOf(c) >= 0),
        "Tag key '%s' cannot contain any of . , - = / :",
        key);
    return key;
  }

  /**
   * @return {@code value}, or {@code ""} for a null value: a key-only tag
   * @throws BaseException INVALID_ARGUMENT for a value that breaks the tag value rules
   */
  private static String validateTagValue(String value) {
    if (value == null) {
      return "";
    }
    validateTagText("Tag value", value);
    return value;
  }

  /** The rules keys and values share. */
  private static void validateTagText(String what, String text) {
    // Length in UTF-16 units, as for names (ValidationUtils): it bounds the characters the column
    // holds on every database.
    ValidationUtils.checkArgument(
        text.length() <= EntityTagAssignmentDAO.MAX_TAG_LENGTH,
        "%s cannot be longer than %d characters.",
        what,
        EntityTagAssignmentDAO.MAX_TAG_LENGTH);
    ValidationUtils.checkArgument(
        text.strip().equals(text), "%s '%s' cannot start or end with a space.", what, text);
    // PostgreSQL cannot store the NUL character in text.
    ValidationUtils.checkArgument(
        text.indexOf('\u0000') < 0, "%s cannot contain the NUL character (\\u0000).", what);
  }

  /** As {@link #resolve}, with the owning securable's row locked until the transaction ends. */
  private TaggedEntity lockedEntity(Session session, TagEntityType type, String entityName) {
    TaggedEntity entity = resolve(session, type, entityName);
    // Locked by id and name: an owner renamed or deleted since it was read is not found.
    RepositoryUtils.lockByKey(
        session,
        entity.ownerClass(),
        entity.ownerId(),
        Map.of("name", entity.ownerName()),
        describe(entity),
        () -> entityNotFound(type, entityName));
    return entity;
  }

  /**
   * Finds the entity {@code entityName} names.
   *
   * @throws BaseException INVALID_ARGUMENT for a name with the wrong number of parts; NOT_FOUND if
   *     no such entity exists
   */
  private TaggedEntity resolve(Session session, TagEntityType type, String entityName) {
    Supplier<BaseException> notFound = () -> entityNotFound(type, entityName);
    String invalidName = "Invalid " + type.getValue() + " entity_name: " + entityName;
    return switch (type) {
      case CATALOGS -> {
        String[] parts = ValidationUtils.splitFullName(entityName, 1, invalidName);
        CatalogInfoDAO catalog =
            RepositoryUtils.getCatalogDaoOpt(session, parts[0]).orElseThrow(notFound);
        yield owned(type, entityName, catalog, CatalogInfoDAO.class, "");
      }
      case SCHEMAS -> {
        String[] parts = ValidationUtils.splitFullName(entityName, 2, invalidName);
        SchemaInfoDAO schema = findSchema(session, parts[0], parts[1]).orElseThrow(notFound);
        yield owned(type, entityName, schema, SchemaInfoDAO.class, "");
      }
      case TABLES -> {
        String[] parts = ValidationUtils.splitFullName(entityName, 3, invalidName);
        TableInfoDAO table = findTable(session, parts).orElseThrow(notFound);
        yield owned(type, entityName, table, TableInfoDAO.class, "");
      }
      case COLUMNS -> {
        // A column name may itself hold dots; the first three parts name the table.
        String[] parts = entityName.split("\\.", 4);
        ValidationUtils.checkArgument(
            parts.length == 4 && Arrays.stream(parts).noneMatch(String::isEmpty), invalidName);
        TableInfoDAO table = findTable(session, parts).orElseThrow(notFound);
        String columnName = findColumnName(session, table.getId(), parts[3]).orElseThrow(notFound);
        yield owned(type, entityName, table, TableInfoDAO.class, columnName);
      }
      case VOLUMES -> {
        String[] parts = ValidationUtils.splitFullName(entityName, 3, invalidName);
        SchemaInfoDAO schema = findSchema(session, parts[0], parts[1]).orElseThrow(notFound);
        VolumeInfoDAO volume =
            repositories.getVolumeRepository().getVolumeDAO(session, schema.getId(), parts[2]);
        yield owned(
            type,
            entityName,
            Optional.ofNullable(volume).orElseThrow(notFound),
            VolumeInfoDAO.class,
            "");
      }
    };
  }

  private static TaggedEntity owned(
      TagEntityType type,
      String entityName,
      IdentifiableDAO owner,
      Class<? extends IdentifiableDAO> ownerClass,
      String columnName) {
    return new TaggedEntity(
        type, entityName, ownerClass, owner.getId(), owner.getName(), columnName);
  }

  private static Optional<SchemaInfoDAO> findSchema(
      Session session, String catalogName, String schemaName) {
    return RepositoryUtils.getCatalogAndSchemaDaoOpt(session, catalogName, schemaName)
        .schemaInfoDAO();
  }

  /** The table the first three of {@code parts} name. */
  private Optional<TableInfoDAO> findTable(Session session, String[] parts) {
    return findSchema(session, parts[0], parts[1])
        .map(
            schema ->
                repositories
                    .getTableRepository()
                    .findBySchemaIdAndName(session, schema.getId(), parts[2]));
  }

  /**
   * The stored name of the table's column {@code name}, matched exactly: a database that compares
   * names case-insensitively returns other spellings too.
   */
  private static Optional<String> findColumnName(Session session, UUID tableId, String name) {
    return session
        .createSelectionQuery(
            "SELECT c.name FROM ColumnInfoDAO c WHERE c.table.id = :tableId AND c.name = :name",
            String.class)
        .setParameter("tableId", tableId)
        .setParameter("name", name)
        .getResultList()
        .stream()
        .filter(name::equals)
        .findFirst();
  }

  private static void bindEntity(SelectionQuery<?> query, TaggedEntity entity) {
    query
        .setParameter("entityId", entity.ownerId())
        .setParameter("entityType", entity.type().getValue())
        .setParameter("columnName", entity.columnName());
  }

  /**
   * The entity's assignments whose key the database finds equal to {@code tagKey}: only the exact
   * key, unless its collation ignores case.
   */
  private static List<EntityTagAssignmentDAO> findMatchingKeys(
      Session session, TaggedEntity entity, String tagKey) {
    SelectionQuery<EntityTagAssignmentDAO> query =
        session.createSelectionQuery(
            "FROM EntityTagAssignmentDAO WHERE " + ENTITY_PREDICATE + " AND tagKey = :tagKey",
            EntityTagAssignmentDAO.class);
    bindEntity(query, entity);
    return query.setParameter("tagKey", tagKey).getResultList();
  }

  /**
   * @throws BaseException ALREADY_EXISTS if the entity has {@code tagKey}; INVALID_ARGUMENT if it
   *     has a key the database treats as the same, which the unique constraint would refuse
   */
  private static void checkKeyIsFree(Session session, TaggedEntity entity, String tagKey) {
    List<EntityTagAssignmentDAO> matches = findMatchingKeys(session, entity, tagKey);
    if (matches.stream().anyMatch(dao -> dao.getTagKey().equals(tagKey))) {
      throw new BaseException(
          ErrorCode.ALREADY_EXISTS,
          "Tag '" + tagKey + "' is already assigned to " + describe(entity) + ".");
    }
    if (!matches.isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "The database treats tag key '"
              + tagKey
              + "' as the same key as one "
              + describe(entity)
              + " already has; it compares keys case-insensitively.");
    }
  }

  /** The entity's assignment with exactly {@code tagKey}. */
  private static EntityTagAssignmentDAO findAssignmentOrThrow(
      Session session, TaggedEntity entity, String tagKey) {
    return findMatchingKeys(session, entity, tagKey).stream()
        .filter(dao -> dao.getTagKey().equals(tagKey))
        .findFirst()
        .orElseThrow(
            () ->
                new BaseException(
                    ErrorCode.NOT_FOUND,
                    "Tag '" + tagKey + "' is not assigned to " + describe(entity) + "."));
  }

  /** Fails if one more assignment on {@code entity} would exceed a limit. */
  private static void checkLimits(Session session, TaggedEntity entity) {
    SelectionQuery<Long> onEntity =
        session.createSelectionQuery(
            "SELECT count(*) FROM EntityTagAssignmentDAO WHERE " + ENTITY_PREDICATE, Long.class);
    bindEntity(onEntity, entity);
    ValidationUtils.checkArgument(
        onEntity.getSingleResult() < MAX_TAGS_PER_ENTITY,
        "%s already has %d tags, the most an entity can have.",
        describe(entity),
        MAX_TAGS_PER_ENTITY);
    if (entity.type() == TagEntityType.COLUMNS) {
      long onColumns =
          session
              .createSelectionQuery(
                  "SELECT count(*) FROM EntityTagAssignmentDAO"
                      + " WHERE entityId = :tableId AND entityType = :columns",
                  Long.class)
              .setParameter("tableId", entity.ownerId())
              .setParameter("columns", TagEntityType.COLUMNS.getValue())
              .getSingleResult();
      ValidationUtils.checkArgument(
          onColumns < MAX_COLUMN_TAGS_PER_TABLE,
          "The table of %s already has %d column tags, the most a table can have.",
          describe(entity),
          MAX_COLUMN_TAGS_PER_TABLE);
    }
  }

  private static String describe(TaggedEntity entity) {
    return entity.type().getValue() + " " + entity.name();
  }

  private static BaseException entityNotFound(TagEntityType type, String entityName) {
    return new BaseException(
        ErrorCode.NOT_FOUND, "Entity not found: " + type.getValue() + " " + entityName);
  }
}
