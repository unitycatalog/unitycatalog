package io.unitycatalog.server.persist.utils;

import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.DependencyList;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.persist.DependencyRepository;
import io.unitycatalog.server.persist.PropertyRepository;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.DependencyDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.UuidEntity;
import io.unitycatalog.server.utils.ValidationUtils;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.dialect.Dialect;
import org.hibernate.dialect.H2Dialect;
import org.hibernate.dialect.MySQLDialect;
import org.hibernate.dialect.PostgreSQLDialect;
import org.hibernate.engine.jdbc.connections.spi.ConnectionProvider;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.query.CommonQueryContract;
import org.hibernate.query.MutationQuery;
import org.hibernate.query.Query;
import org.hibernate.query.SelectionQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RepositoryUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(RepositoryUtils.class);

  /**
   * Acquires the table row lock shared by the Delta and Iceberg commit paths, so concurrent commits
   * on the same table serialize; table deletion and rename wait for them through {@link
   * #lockByKey}. A lock-wait timeout or deadlock victim is reported as {@code lockContentionError}
   * (rolling back only this transaction) rather than leaking the ORM exception; each caller passes
   * the code whose client reaction is safe for it:
   *
   * <ul>
   *   <li><b>Delta</b> passes {@code COMMIT_STATE_UNKNOWN} (500). Failing to acquire the lock does
   *       not reveal whether the logical commit landed: the lock holder may be this same commit's
   *       own earlier attempt (a slow client retry carrying the same UUID) that goes on to succeed.
   *       A conflict would let the client conclude it did not land and rebase, committing the same
   *       change twice. Delta commits are deduplicated by that UUID (or by content), so the client
   *       instead resends the identical request and the server resolves it to the true outcome.
   *   <li><b>Iceberg</b> passes {@code UPDATE_REQUIREMENT_CONFLICT} (409). An Iceberg commit is a
   *       compare-and-swap on the expected metadata location, so a retry after an earlier attempt
   *       landed fails that check and the client rebuilds; it cannot double-commit. A 409 is
   *       therefore safe and lets the Iceberg client retry transparently, whereas a 500 would
   *       surface to the user. Iceberg has no server-side deduplication that a resend could
   *       exploit.
   * </ul>
   *
   * <p>The row is locked first and read second. Refreshing the entity under the lock would load its
   * columns with an outer join, and on PostgreSQL Hibernate locks such a query in a separate
   * statement after the read, so a commit that waited for the lock would continue on the state it
   * read before the other commit landed. The re-read is a locking read as well. A table deleted
   * while this waited for the lock is reported as {@link ErrorCode#TABLE_NOT_FOUND}.
   *
   * @param session the Hibernate session running the commit transaction
   * @param dao the table row to lock; re-read after the lock is held
   * @param tableId the table id, used as a fallback in the error message
   * @param tableFullNameForLogging the table's full name for the error message, if known
   * @param lockContentionError the error code to raise when the lock cannot be acquired
   */
  public static void lockTableForCommit(
      Session session,
      TableInfoDAO dao,
      UUID tableId,
      Optional<String> tableFullNameForLogging,
      ErrorCode lockContentionError) {
    String tableName = tableFullNameForLogging.orElseGet(tableId::toString);
    try {
      UUID locked =
          session
              .createSelectionQuery("select id from TableInfoDAO where id = :id", UUID.class)
              .setParameter("id", dao.getId())
              .setHibernateLockMode(LockMode.PESSIMISTIC_WRITE)
              .getSingleResultOrNull();
      if (locked == null) {
        throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + tableName);
      }
      // The caller read dao in this transaction and its row is now locked, so the locking re-read
      // finds it. lockByKeyOrNull's guard covers an entity it reads first, with a plain read.
      refreshUnderLock(session, dao, LockMode.PESSIMISTIC_WRITE);
    } catch (RuntimeException e) {
      // The lock query wraps Hibernate's lock exception in a JPA one, so check the cause as well.
      // A deadlock victim arrives as OptimisticLockException wrapping LockAcquisitionException.
      if (!isLockFailure(e) && !isLockFailure(e.getCause())) {
        throw e;
      }
      throw new BaseException(
          lockContentionError,
          "Concurrent modification in progress on table " + tableName + "; retry the request.",
          e);
    }
  }

  /**
   * Locks the row of {@code type} identified by {@code id} and every {@code key} attribute (for
   * example {@code name}), and returns it refreshed. A statement that changes a row must name it by
   * its id plus the key the request used, so a concurrent rename or delete of the row makes the
   * statement miss it instead of acting on a different object. Attribute names must be code
   * constants, never request values. {@code description} (for example {@code "table t"}) names the
   * row in the lock-contention message.
   *
   * @throws BaseException {@code notFound} if no row matches, or the row is not in this REPEATABLE
   *     READ transaction's snapshot; {@link ErrorCode#UNAVAILABLE} if the lock cannot be acquired
   *     (timeout or deadlock victim)
   */
  public static <T extends UuidEntity> T lockByKey(
      Session session,
      Class<T> type,
      UUID id,
      Map<String, Object> key,
      String description,
      Supplier<BaseException> notFound) {
    T locked = lockByKeyOrNull(session, type, id, key, description, LockMode.PESSIMISTIC_WRITE);
    if (locked == null) {
      throw notFound.get();
    }
    return locked;
  }

  /**
   * As {@link #lockByKey}, but a shared lock: it waits for a concurrent exclusive lock on the row
   * (a delete or update of it) and holds off a later one until the transaction ends, while shared
   * locks of other transactions do not wait for each other on PostgreSQL and MySQL (H2 has no
   * shared row lock and takes an exclusive one). A create takes it on its parent row, so that a
   * delete of the parent and the create are serialized and a create after the delete finds no
   * parent.
   */
  public static <T extends UuidEntity> T lockSharedByKey(
      Session session,
      Class<T> type,
      UUID id,
      Map<String, Object> key,
      String description,
      Supplier<BaseException> notFound) {
    T locked = lockByKeyOrNull(session, type, id, key, description, LockMode.PESSIMISTIC_READ);
    if (locked == null) {
      throw notFound.get();
    }
    return locked;
  }

  /**
   * Reads the entity with a name, with a write lock on its row until the transaction ends. The id
   * is read first without a lock, then the row is locked by its id and name: names have no index on
   * MySQL, where a locking read by name locks every row and gap it scans, so it could deadlock with
   * a concurrent insert. A rename that commits in between makes the locked read miss, and the
   * database compares the name as for every lookup by name. Call it in a READ COMMITTED
   * transaction: under MySQL's default REPEATABLE READ, the id read fixes the transaction's
   * snapshot, so reads after the lock would not see rows committed while it waited.
   *
   * @param session the session of the transaction
   * @param entityClass the entity's class
   * @param name the entity's name
   * @return the entity, or null if no row with the name is visible to this transaction
   * @throws BaseException with UNAVAILABLE, to retry, if the lock is not acquired
   */
  public static <T extends IdentifiableDAO> T getForUpdateByName(
      Session session, Class<T> entityClass, String name) {
    UUID id =
        session
            .createSelectionQuery(
                "SELECT id FROM " + entityClass.getSimpleName() + " WHERE name = :name", UUID.class)
            .setParameter("name", name)
            .setMaxResults(1)
            .getSingleResultOrNull();
    if (id == null) {
      return null;
    }
    return lockByKeyOrNull(
        session,
        entityClass,
        id,
        Map.of("name", name),
        "'" + name + "'",
        LockMode.PESSIMISTIC_WRITE);
  }

  /**
   * Reads the entity with an id, with a write lock on its row until the transaction ends.
   *
   * @param session the session of the transaction
   * @param entityClass the entity's class
   * @param id the entity's id
   * @return the entity, or null if no row with the id is visible to this transaction
   * @throws BaseException with UNAVAILABLE, to retry, if the lock is not acquired
   */
  public static <T extends IdentifiableDAO> T getForUpdate(
      Session session, Class<T> entityClass, UUID id) {
    return lockByKeyOrNull(
        session, entityClass, id, Map.of(), id.toString(), LockMode.PESSIMISTIC_WRITE);
  }

  /**
   * As {@link #lockByKey}, but null where that throws {@code notFound}, and with a given lock mode.
   */
  private static <T extends UuidEntity> T lockByKeyOrNull(
      Session session,
      Class<T> type,
      UUID id,
      Map<String, Object> key,
      String description,
      LockMode lockMode) {
    return unavailableOnLockFailure(
        description,
        () -> {
          SelectionQuery<UUID> query =
              session.createSelectionQuery(
                  "select id from " + type.getSimpleName() + " where " + predicate(key),
                  UUID.class);
          bindKey(query, id, key);
          if (query.setHibernateLockMode(lockMode).getSingleResultOrNull() == null) {
            return null;
          }
          // An entity already in the session is returned as it was first read.
          T locked = session.find(type, id);
          if (locked == null) {
            // Not in the snapshot of a REPEATABLE READ transaction that began before it committed.
            return null;
          }
          refreshUnderLock(session, locked, lockMode);
          return locked;
        });
  }

  /**
   * Sets the {@code set} attributes (and no others) on the {@code locked} row, identified by its id
   * and {@code key}, then refreshes {@code locked}. Attribute names must be code constants. A value
   * may be null.
   *
   * <p>A write names the row it locked by id and key, as {@link #lockByKey} does, so it fails
   * closed if the row changed. Under the lock, setters on a {@code @DynamicUpdate} entity would
   * write the same columns, so this is a convention and not needed for correctness.
   *
   * @throws BaseException {@code notFound} if no row matches
   */
  public static void updateByKey(
      Session session,
      UuidEntity locked,
      Map<String, Object> key,
      Map<String, Object> set,
      Supplier<BaseException> notFound) {
    String assignments =
        set.keySet().stream().map(a -> a + " = :set_" + a).collect(Collectors.joining(", "));
    MutationQuery update =
        session.createMutationQuery(
            "update "
                + session.getEntityName(locked)
                + " set "
                + assignments
                + " where "
                + predicate(key));
    bindKey(update, locked.getId(), key);
    set.forEach((attribute, value) -> update.setParameter("set_" + attribute, value));
    if (update.executeUpdate() == 0) {
      throw notFound.get();
    }
    session.refresh(locked, LockMode.PESSIMISTIC_WRITE);
  }

  /**
   * Re-reads {@code entity} with a locking read once a query that selects only its id has locked
   * its row. On MySQL's default REPEATABLE READ a plain read returns the snapshot the transaction
   * took at its first read, which can be from before a commit that held the lock. Hibernate makes
   * no locking read for an entity it already holds locked: a locking query that returned the entity
   * itself would leave this refresh a plain read. An entity already locked was re-read here under
   * the same lock earlier in the transaction, so it is current. That holds only while every path
   * that locks an entity re-reads it through this method; a new one must too, with the lock mode it
   * took. An entity this transaction changed is at WRITE, which ranks above PESSIMISTIC_WRITE, once
   * the lock query's auto-flush writes it, and is re-read too: with {@code @DynamicUpdate} the
   * columns it did not change can predate the lock. The flush leaves no pending change to discard.
   */
  private static void refreshUnderLock(Session session, Object entity, LockMode lockMode) {
    if (session.getCurrentLockMode(entity) != lockMode) {
      session.refresh(entity, lockMode);
    }
  }

  /**
   * Deletes the {@code locked} row, identified by its id and {@code key}, and detaches it. This is
   * a bulk delete, so Hibernate's cascades do not run: delete the row's children first.
   *
   * @throws BaseException {@code notFound} if no row matches
   */
  public static void deleteByKey(
      Session session,
      UuidEntity locked,
      Map<String, Object> key,
      Supplier<BaseException> notFound) {
    MutationQuery delete =
        session.createMutationQuery(
            "delete from " + session.getEntityName(locked) + " where " + predicate(key));
    bindKey(delete, locked.getId(), key);
    if (delete.executeUpdate() == 0) {
      throw notFound.get();
    }
    session.detach(locked);
  }

  /** Whether any {@code type} row has {@code parentId} as its {@code parentAttribute}. */
  public static boolean hasChildren(
      Session session, Class<?> type, String parentAttribute, UUID parentId) {
    return !session
        .createSelectionQuery(
            "select id from " + type.getSimpleName() + " where " + parentAttribute + " = :parentId",
            UUID.class)
        .setParameter("parentId", parentId)
        .setMaxResults(1)
        .getResultList()
        .isEmpty();
  }

  /** The error for a change that raced this request: the request did nothing and can be retried. */
  public static BaseException concurrentModification(String description) {
    return concurrentModification(description, null);
  }

  private static BaseException concurrentModification(String description, Throwable cause) {
    return new BaseException(
        ErrorCode.UNAVAILABLE,
        "Concurrent modification in progress on " + description + "; retry the request.",
        cause);
  }

  /**
   * Runs {@code work} in the transaction open on {@code session} with each row lock wait bounded by
   * {@code seconds}, instead of the database's own lock timeout, which by default is to wait
   * forever on PostgreSQL and 50 seconds on MySQL. PostgreSQL's bound is {@code SET LOCAL}, so it
   * ends with the transaction and is not set back. MySQL's and H2's belong to the pooled connection
   * and are set back when {@code work} ends, even when it fails. If that fails, the pool closes the
   * connection instead of lending it out with the bound, and that failure is thrown, unless {@code
   * work} failed: its failure, such as a lock timeout, is thrown instead. Other databases keep
   * their own timeout. Only row lock waits are bounded, not the total time spent in {@code work}.
   */
  public static <R> R withLockTimeout(Session session, int seconds, Supplier<R> work) {
    Dialect dialect =
        session
            .getSessionFactory()
            .unwrap(SessionFactoryImplementor.class)
            .getJdbcServices()
            .getDialect();
    if (dialect instanceof PostgreSQLDialect) {
      // Not set back: after a lock timeout the transaction runs no other statement.
      execute(session, "SET LOCAL lock_timeout = '" + seconds + "s'");
      return work.get();
    }
    String read;
    IntFunction<String> set;
    int bound;
    if (dialect instanceof MySQLDialect) {
      read = "SELECT @@SESSION.innodb_lock_wait_timeout";
      set = value -> "SET SESSION innodb_lock_wait_timeout = " + value;
      bound = seconds;
    } else if (dialect instanceof H2Dialect) {
      read = "CALL LOCK_TIMEOUT()";
      set = value -> "SET LOCK_TIMEOUT " + value;
      bound = seconds * 1000;
    } else {
      return work.get();
    }
    int previous =
        session.doReturningWork(
            connection -> {
              try (Statement statement = connection.createStatement();
                  ResultSet result = statement.executeQuery(read)) {
                result.next();
                return result.getInt(1);
              }
            });
    if (previous == bound) {
      return work.get();
    }
    executeOrEvict(session, set.apply(bound));
    R result;
    try {
      result = work.get();
    } catch (Throwable e) {
      try {
        executeOrEvict(session, set.apply(previous));
      } catch (RuntimeException setBackFailure) {
        // The connection is evicted; the work's failure, such as a lock timeout to retry, is the
        // one to report.
        e.addSuppressed(setBackFailure);
      }
      throw e;
    }
    executeOrEvict(session, set.apply(previous));
    return result;
  }

  /**
   * Runs {@code sql}, which changes a session setting; if it fails, the setting may or may not have
   * changed, so the pool closes the connection instead of lending it again.
   */
  private static void executeOrEvict(Session session, String sql) {
    session.doWork(
        connection -> {
          try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
          } catch (SQLException | RuntimeException e) {
            try {
              session
                  .getSessionFactory()
                  .unwrap(SessionFactoryImplementor.class)
                  .getServiceRegistry()
                  .requireService(ConnectionProvider.class)
                  .unwrap(DataSource.class)
                  .unwrap(HikariDataSource.class)
                  .evictConnection(connection);
            } catch (SQLException | RuntimeException evictFailure) {
              // The setting's failure is the one to report.
              e.addSuppressed(evictFailure);
              LOGGER.warn(
                  "Failed to evict the connection after a lock timeout setting failed",
                  evictFailure);
            }
            throw e;
          }
        });
  }

  private static void execute(Session session, String sql) {
    session.doWork(
        connection -> {
          try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
          }
        });
  }

  /**
   * Runs a locking operation; a lock timeout or deadlock victim becomes {@code UNAVAILABLE} (503).
   * The caller must roll back its transaction before retrying. The Iceberg REST spec lists 503, not
   * 409, for drop table, and the Iceberg client reads a 409 on drop as "already exists".
   */
  public static <R> R unavailableOnLockFailure(String description, Supplier<R> lockingRead) {
    try {
      return lockingRead.get();
    } catch (RuntimeException e) {
      if (!isLockFailure(e) && !isLockFailure(e.getCause())) {
        throw e;
      }
      throw concurrentModification(description, e);
    }
  }

  private static void bindKey(CommonQueryContract query, UUID id, Map<String, Object> key) {
    query.setParameter("id", id);
    key.forEach((attribute, value) -> query.setParameter("key_" + attribute, value));
  }

  /**
   * {@code id = :id and a = :key_a ...}: the row's id plus each key attribute. Key parameters are
   * prefixed so a key attribute can never replace the {@code :id} binding.
   */
  private static String predicate(Map<String, Object> key) {
    return "id = :id"
        + key.keySet().stream()
            .map(a -> " and " + a + " = :key_" + a)
            .collect(Collectors.joining());
  }

  /**
   * Whether {@code failure} reports that a lock was not acquired: a lock-wait failure, a lock
   * timeout, or a deadlock victim. {@code LockTimeoutException} is a {@code
   * LockAcquisitionException}.
   */
  private static boolean isLockFailure(Throwable failure) {
    return failure instanceof jakarta.persistence.PessimisticLockException
        || failure instanceof jakarta.persistence.LockTimeoutException
        || failure instanceof org.hibernate.PessimisticLockException
        || failure instanceof org.hibernate.exception.LockAcquisitionException;
  }

  /**
   * Sets the stored properties of an entity on its API model. Leaves the model unchanged when the
   * entity has no properties.
   *
   * @param entityInfo the API model to fill in
   * @param setProperties the model's properties setter, for example {@code
   *     CatalogInfo::setProperties}
   * @param uuid the entity's id
   * @param entityType the entity type the properties are stored under, for example {@code
   *     Constants.CATALOG}
   * @param session the session to read the properties with
   * @return {@code entityInfo}
   */
  public static <T> T attachProperties(
      T entityInfo,
      BiConsumer<T, Map<String, String>> setProperties,
      String uuid,
      String entityType,
      Session session) {
    return attachProperties(
        entityInfo,
        setProperties,
        PropertyRepository.findProperties(session, UUID.fromString(uuid), entityType));
  }

  /** Variant for properties that are already loaded, as when listing a page of entities. */
  public static <T> T attachProperties(
      T entityInfo,
      BiConsumer<T, Map<String, String>> setProperties,
      List<PropertyDAO> properties) {
    if (!properties.isEmpty()) {
      setProperties.accept(entityInfo, PropertyDAO.toMap(properties));
    }
    return entityInfo;
  }

  public static boolean isViewLike(String tableTypeValue) {
    return TableType.METRIC_VIEW.getValue().equals(tableTypeValue)
        || TableType.VIEW.getValue().equals(tableTypeValue);
  }

  public static void attachDependencies(
      TableInfo tableInfo,
      TableInfoDAO tableInfoDAO,
      Session session,
      DependencyRepository dependencyRepository) {
    if (isViewLike(tableInfoDAO.getType())) {
      List<DependencyDAO> deps =
          dependencyRepository.getDependencies(
              session, tableInfoDAO.getId(), DependencyDAO.DependentType.TABLE);
      tableInfo.setViewDependencies(
          new DependencyList().dependencies(DependencyDAO.toDependencyList(deps)));
    }
  }

  /** Splits a registered model full name (catalog.schema.model) into its three parts. */
  public static String[] parseRegisteredModelFullName(String fullName) {
    return ValidationUtils.splitFullName(fullName, 3, "Invalid registered model name: " + fullName);
  }

  public static String getAssetFullName(String catalogName, String schemaName, String assetName) {
    return catalogName + "." + schemaName + "." + assetName;
  }

  public static Optional<CatalogInfoDAO> getCatalogDaoOpt(Session session, String name) {
    Query<CatalogInfoDAO> query =
        session.createQuery("FROM CatalogInfoDAO WHERE name = :value", CatalogInfoDAO.class);
    query.setParameter("value", name);
    query.setMaxResults(1);
    return query.uniqueResultOptional();
  }

  public static Optional<SchemaInfoDAO> getSchemaDaoOpt(
      Session session, UUID catalogId, String schemaName) {
    Query<SchemaInfoDAO> query =
        session.createQuery(
            "FROM SchemaInfoDAO WHERE name = :name and catalogId = :catalogId",
            SchemaInfoDAO.class);
    query.setParameter("name", schemaName);
    query.setParameter("catalogId", catalogId);
    query.setMaxResults(1);
    return query.uniqueResultOptional();
  }

  public record CatalogAndSchemaDaoOpt(
      Optional<CatalogInfoDAO> catalogInfoDAO, Optional<SchemaInfoDAO> schemaInfoDAO) {}

  public record CatalogAndSchemaDao(CatalogInfoDAO catalogInfoDAO, SchemaInfoDAO schemaInfoDAO) {}

  public static CatalogAndSchemaDaoOpt getCatalogAndSchemaDaoOpt(
      Session session, String catalogName, String schemaName) {
    Optional<CatalogInfoDAO> catalog = getCatalogDaoOpt(session, catalogName);
    if (catalog.isEmpty()) {
      return new CatalogAndSchemaDaoOpt(Optional.empty(), Optional.empty());
    }
    Optional<SchemaInfoDAO> schema = getSchemaDaoOpt(session, catalog.get().getId(), schemaName);
    return new CatalogAndSchemaDaoOpt(catalog, schema);
  }

  public static CatalogAndSchemaDao getCatalogAndSchemaDaoOrThrow(
      Session session, String catalogName, String schemaName) {
    CatalogAndSchemaDaoOpt catalogAndSchemaDaoOpt =
        getCatalogAndSchemaDaoOpt(session, catalogName, schemaName);
    return new CatalogAndSchemaDao(
        catalogAndSchemaDaoOpt
            .catalogInfoDAO()
            .orElseThrow(
                () ->
                    new BaseException(
                        ErrorCode.CATALOG_NOT_FOUND, "Catalog not found: " + catalogName)),
        catalogAndSchemaDaoOpt
            .schemaInfoDAO()
            .orElseThrow(
                () ->
                    new BaseException(
                        ErrorCode.SCHEMA_NOT_FOUND,
                        "Schema not found: " + catalogName + "." + schemaName)));
  }

  public record CatalogAndSchemaNames(String catalogName, String schemaName) {}

  /**
   * Retrieves the catalog and schema names for a given schema ID.
   *
   * <p>This method performs a lookup to find the schema by its UUID, then retrieves the associated
   * catalog information. It returns both the catalog and schema names as a pair.
   *
   * @param session the Hibernate session used to query the database
   * @param schemaId the unique identifier of the schema
   * @return a CatalogAndSchemaNames record
   * @throws BaseException with ErrorCode.SCHEMA_NOT_FOUND or ErrorCode.CATALOG_NOT_FOUND if the
   *     schema or its parent catalog is not found
   */
  public static CatalogAndSchemaNames getCatalogAndSchemaNames(Session session, UUID schemaId) {
    SchemaInfoDAO schemaInfoDAO = session.get(SchemaInfoDAO.class, schemaId);
    if (schemaInfoDAO == null) {
      throw new BaseException(ErrorCode.SCHEMA_NOT_FOUND, "Schema not found: " + schemaId);
    }
    CatalogInfoDAO catalogInfoDAO = session.get(CatalogInfoDAO.class, schemaInfoDAO.getCatalogId());
    if (catalogInfoDAO == null) {
      throw new BaseException(
          ErrorCode.CATALOG_NOT_FOUND, "Catalog not found: " + schemaInfoDAO.getCatalogId());
    }
    return new CatalogAndSchemaNames(catalogInfoDAO.getName(), schemaInfoDAO.getName());
  }
}
