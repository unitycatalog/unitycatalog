package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.hibernate.LockMode;
import org.hibernate.LockOptions;
import org.hibernate.Session;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.internal.ExceptionConverterImpl;
import org.hibernate.query.SelectionQuery;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class RepositoryUtilsTest {

  private static final UUID TABLE_ID = UUID.randomUUID();
  private static final Supplier<BaseException> NOT_FOUND =
      () -> new BaseException(ErrorCode.CATALOG_NOT_FOUND, "Catalog not found");

  // The by-key helpers work on any entity with a UUID id; catalogs stand in for every type.
  @TempDatabase private static TestDatabase testDatabase;

  /**
   * A failed pessimistic lock acquisition means a concurrent commit or deletion holds the lock; the
   * caller decides how that surfaces (Delta as the retryable {@code COMMIT_STATE_UNKNOWN}, Iceberg
   * as an {@code UPDATE_REQUIREMENT_CONFLICT}; {@code lockByKey}, used by table deletion, as {@code
   * UNAVAILABLE}), never as a leaked ORM exception. The lock query passes the dialect's exception
   * through Hibernate's exception converter, so each failure here is the converter's output for one
   * dialect exception.
   */
  static RuntimeException[] lockAcquisitionFailures() {
    ExceptionConverterImpl converter =
        new ExceptionConverterImpl(
            mock(SharedSessionContractImplementor.class, RETURNS_DEEP_STUBS));
    LockOptions lockOptions = new LockOptions(LockMode.PESSIMISTIC_WRITE);
    return Stream.of(
            // The lock wait failed: PostgreSQL SQLSTATE 55P03, H2 error 50200, or MySQL error 1205.
            new org.hibernate.PessimisticLockException("locked", new SQLException("locked"), "sql"),
            // A deadlock victim: PostgreSQL SQLSTATE 40P01, H2 error 40001,
            // or MySQL SQLSTATE 40001.
            new org.hibernate.exception.LockAcquisitionException(
                "locked", new SQLException("locked")),
            // The lock wait timed out, for example MySQL SQLSTATE 41000.
            new org.hibernate.exception.LockTimeoutException(
                "timed out", new SQLException("timed out")))
        .map(failure -> converter.convert(failure, lockOptions))
        .toArray(RuntimeException[]::new);
  }

  /** The row-lock query, selecting the row's id, that lockTableForCommit and lockByKey run. */
  @SuppressWarnings("unchecked")
  private static SelectionQuery<UUID> lockQuery(Session session) {
    SelectionQuery<UUID> query = mock(SelectionQuery.class, RETURNS_SELF);
    when(session.createSelectionQuery(any(String.class), any(Class.class))).thenReturn(query);
    return query;
  }

  @ParameterizedTest
  @MethodSource("lockAcquisitionFailures")
  public void lockFailureRaisesTheCallerSuppliedError(RuntimeException lockFailure) {
    Session session = mock();
    TableInfoDAO dao = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenThrow(lockFailure);

    // Delta callers ask for COMMIT_STATE_UNKNOWN...
    assertThatThrownBy(
            () ->
                RepositoryUtils.lockTableForCommit(
                    session,
                    dao,
                    TABLE_ID,
                    Optional.of("cat.sch.tbl"),
                    ErrorCode.COMMIT_STATE_UNKNOWN))
        .isInstanceOf(BaseException.class)
        .hasCause(lockFailure)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.COMMIT_STATE_UNKNOWN);

    // ...the Iceberg caller asks for a conflict, and gets exactly that.
    assertThatThrownBy(
            () ->
                RepositoryUtils.lockTableForCommit(
                    session,
                    dao,
                    TABLE_ID,
                    Optional.of("cat.sch.tbl"),
                    ErrorCode.UPDATE_REQUIREMENT_CONFLICT))
        .isInstanceOf(BaseException.class)
        .hasCause(lockFailure)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.UPDATE_REQUIREMENT_CONFLICT);
  }

  /** The re-read takes the lock too, so its lock failure is reported like the lock query's. */
  @ParameterizedTest
  @MethodSource("lockAcquisitionFailures")
  public void lockFailureOnTheReReadRaisesTheCallerSuppliedError(RuntimeException lockFailure) {
    Session session = mock();
    TableInfoDAO dao = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenReturn(TABLE_ID);
    when(session.getCurrentLockMode(dao)).thenReturn(LockMode.READ);
    doThrow(lockFailure).when(session).refresh(dao, LockMode.PESSIMISTIC_WRITE);

    assertThatThrownBy(
            () ->
                RepositoryUtils.lockTableForCommit(
                    session,
                    dao,
                    TABLE_ID,
                    Optional.of("cat.sch.tbl"),
                    ErrorCode.COMMIT_STATE_UNKNOWN))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.COMMIT_STATE_UNKNOWN);
              assertThat(e.getCause()).isSameAs(lockFailure);
            });
  }

  /**
   * An entity this transaction already holds locked was re-read under that lock. Refreshing it
   * again would be a plain read, which on MySQL's REPEATABLE READ returns an older snapshot.
   */
  @Test
  public void anAlreadyLockedTableIsNotReRead() {
    Session session = mock();
    TableInfoDAO dao = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenReturn(TABLE_ID);
    when(session.getCurrentLockMode(dao)).thenReturn(LockMode.PESSIMISTIC_WRITE);

    RepositoryUtils.lockTableForCommit(
        session, dao, TABLE_ID, Optional.empty(), ErrorCode.COMMIT_STATE_UNKNOWN);

    verify(session, never()).refresh(any(), any(LockMode.class));
  }

  /** WRITE, a change this transaction flushed, ranks above PESSIMISTIC_WRITE but is re-read. */
  @Test
  public void tableThisTransactionChangedIsReRead() {
    Session session = mock();
    TableInfoDAO dao = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenReturn(TABLE_ID);
    when(session.getCurrentLockMode(dao)).thenReturn(LockMode.WRITE);

    RepositoryUtils.lockTableForCommit(
        session, dao, TABLE_ID, Optional.empty(), ErrorCode.COMMIT_STATE_UNKNOWN);

    verify(session).refresh(dao, LockMode.PESSIMISTIC_WRITE);
  }

  /**
   * Any non-lock failure must propagate unchanged rather than be masked as a lock-contention error.
   */
  @Test
  public void nonLockFailurePropagatesUnchanged() {
    Session session = mock();
    TableInfoDAO dao = mock();
    IllegalStateException unexpected = new IllegalStateException("boom");
    when(lockQuery(session).getSingleResultOrNull()).thenThrow(unexpected);

    assertThatThrownBy(
            () ->
                RepositoryUtils.lockTableForCommit(
                    session, dao, TABLE_ID, Optional.empty(), ErrorCode.COMMIT_STATE_UNKNOWN))
        .isSameAs(unexpected);
  }

  private UUID persistCatalog(String name, String comment) {
    UUID id = UUID.randomUUID();
    inTransaction(
        session -> {
          session.persist(
              CatalogInfoDAO.builder().id(id).name(name).comment(comment).owner("owner").build());
          return null;
        });
    return id;
  }

  private <R> R inTransaction(TransactionManager.DatabaseOperation<R> work) {
    return TransactionManager.executeWithTransaction(
        testDatabase.sessionFactory(), work, "Failed in test", /* readOnly= */ false);
  }

  private CatalogInfoDAO findCatalog(UUID id) {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return session.get(CatalogInfoDAO.class, id);
    }
  }

  /** A row is found only when its id and every key attribute match. */
  @Test
  public void lockByKeyFindsTheRowOnlyWhenIdAndKeyBothMatch() {
    UUID id = persistCatalog("lock_by_key", "c");
    UUID otherId = persistCatalog("lock_by_key_other", "other");
    Map<String, Object> key = Map.of("name", "lock_by_key", "owner", "owner");

    inTransaction(
        session -> {
          assertThat(
                  RepositoryUtils.lockByKey(
                          session, CatalogInfoDAO.class, id, key, "catalog lock_by_key", NOT_FOUND)
                      .getComment())
              .isEqualTo("c");
          for (Map<String, Object> wrongKey :
              List.of(
                  Map.<String, Object>of("name", "renamed", "owner", "owner"),
                  Map.<String, Object>of("name", "lock_by_key", "owner", "other"),
                  // A key attribute named like the id must not replace the id being locked.
                  Map.<String, Object>of("id", otherId))) {
            assertThatThrownBy(
                    () ->
                        RepositoryUtils.lockByKey(
                            session, CatalogInfoDAO.class, id, wrongKey, "catalog", NOT_FOUND))
                .isInstanceOfSatisfying(
                    BaseException.class,
                    e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.CATALOG_NOT_FOUND));
          }
          assertThatThrownBy(
                  () ->
                      RepositoryUtils.lockByKey(
                          session,
                          CatalogInfoDAO.class,
                          UUID.randomUUID(),
                          key,
                          "catalog",
                          NOT_FOUND))
              .isInstanceOfSatisfying(
                  BaseException.class,
                  e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.CATALOG_NOT_FOUND));
          return null;
        });
  }

  /** A failed lock acquisition is UNAVAILABLE and names the entity, never an ORM exception. */
  @ParameterizedTest
  @MethodSource("lockAcquisitionFailures")
  public void lockByKeyReportsALockFailureAsUnavailable(RuntimeException lockFailure) {
    Session session = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenThrow(lockFailure);

    assertThatThrownBy(
            () ->
                RepositoryUtils.lockByKey(
                    session,
                    TableInfoDAO.class,
                    TABLE_ID,
                    Map.of("name", "tbl"),
                    "table tbl",
                    NOT_FOUND))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE);
              assertThat(e.getCause()).isSameAs(lockFailure);
              assertThat(e.getMessage())
                  .contains("Concurrent modification in progress on table tbl");
            });
  }

  /** The re-read takes the lock too, so its lock failure is UNAVAILABLE like the lock query's. */
  @ParameterizedTest
  @MethodSource("lockAcquisitionFailures")
  public void lockByKeyReportsALockFailureOnTheReReadAsUnavailable(RuntimeException lockFailure) {
    Session session = mock();
    TableInfoDAO dao = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenReturn(TABLE_ID);
    when(session.find(TableInfoDAO.class, TABLE_ID)).thenReturn(dao);
    when(session.getCurrentLockMode(dao)).thenReturn(LockMode.READ);
    doThrow(lockFailure).when(session).refresh(dao, LockMode.PESSIMISTIC_WRITE);

    assertThatThrownBy(
            () ->
                RepositoryUtils.lockByKey(
                    session,
                    TableInfoDAO.class,
                    TABLE_ID,
                    Map.of("name", "tbl"),
                    "table tbl",
                    NOT_FOUND))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE);
              assertThat(e.getCause()).isSameAs(lockFailure);
            });
  }

  /**
   * A row the lock query found can be missing from the plain read that follows, on MySQL's
   * REPEATABLE READ when it committed after the transaction's snapshot; that is not found.
   */
  @Test
  public void lockByKeyReportsARowMissingFromTheReReadAsNotFound() {
    Session session = mock();
    when(lockQuery(session).getSingleResultOrNull()).thenReturn(TABLE_ID);
    when(session.find(TableInfoDAO.class, TABLE_ID)).thenReturn(null);

    assertThatThrownBy(
            () ->
                RepositoryUtils.lockByKey(
                    session,
                    TableInfoDAO.class,
                    TABLE_ID,
                    Map.of("name", "tbl"),
                    "table tbl",
                    NOT_FOUND))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.CATALOG_NOT_FOUND));
    verify(session, never()).refresh(any(), any(LockMode.class));
  }

  /** Hibernate records the lock the re-read took, so a second lock in the transaction skips it. */
  @Test
  public void lockByKeyLeavesTheEntityLockedForTheRestOfTheTransaction() {
    UUID id = persistCatalog("lock_twice", "c");
    Map<String, Object> key = Map.of("name", "lock_twice");
    inTransaction(
        session -> {
          CatalogInfoDAO first =
              RepositoryUtils.lockByKey(
                  session, CatalogInfoDAO.class, id, key, "catalog", NOT_FOUND);
          assertThat(session.getCurrentLockMode(first)).isEqualTo(LockMode.PESSIMISTIC_WRITE);
          assertThat(
                  RepositoryUtils.lockByKey(
                      session, CatalogInfoDAO.class, id, key, "catalog", NOT_FOUND))
              .isSameAs(first);
          return null;
        });
  }

  /**
   * The entity returned reflects a change another transaction committed after this one first read
   * it. When this transaction changed nothing, only a locking re-read sees it on MySQL's REPEATABLE
   * READ. When it changed another column first, its flush wrote over the committed row, so the
   * re-read returns this transaction's own row version; without it the entity keeps the old owner.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void lockByKeyReadsAChangeCommittedAfterTheFirstRead(boolean changedHere) {
    UUID id = persistCatalog("lock_reread", "c");
    inTransaction(
        session -> {
          CatalogInfoDAO entity = session.get(CatalogInfoDAO.class, id);
          inTransaction(
              other -> {
                other.get(CatalogInfoDAO.class, id).setOwner("other");
                return null;
              });
          if (changedHere) {
            entity.setComment("changed");
          }
          CatalogInfoDAO locked =
              RepositoryUtils.lockByKey(
                  session,
                  CatalogInfoDAO.class,
                  id,
                  Map.of("name", "lock_reread"),
                  "catalog",
                  NOT_FOUND);
          assertThat(locked.getOwner()).isEqualTo("other");
          assertThat(locked.getComment()).isEqualTo(changedHere ? "changed" : "c");
          return null;
        });
  }

  /**
   * The update writes only the given columns, so a column another transaction changed after this
   * one read the row keeps its committed value, and the entity is refreshed to show it.
   */
  @Test
  public void updateByKeyWritesOnlyTheGivenColumns() {
    UUID id = persistCatalog("update_by_key", "before");
    try (Session stale = testDatabase.sessionFactory().openSession()) {
      stale.beginTransaction();
      CatalogInfoDAO entity = stale.get(CatalogInfoDAO.class, id);
      inTransaction(
          session -> {
            session
                .createMutationQuery("update CatalogInfoDAO set comment = 'after' where id = :id")
                .setParameter("id", id)
                .executeUpdate();
            return null;
          });

      RepositoryUtils.updateByKey(
          stale, entity, Map.of("name", "update_by_key"), Map.of("name", "updated"), NOT_FOUND);
      assertThat(entity.getName()).isEqualTo("updated");
      assertThat(entity.getComment()).isEqualTo("after");
      stale.getTransaction().commit();
    }

    CatalogInfoDAO updated = findCatalog(id);
    assertThat(updated.getName()).isEqualTo("updated");
    assertThat(updated.getComment()).isEqualTo("after");
  }

  /** An update or delete whose key no longer matches changes nothing and reports not found. */
  @Test
  public void updateByKeyAndDeleteByKeyMatchNothingWhenTheKeyDiffers() {
    UUID id = persistCatalog("by_key", "c");
    inTransaction(
        session -> {
          CatalogInfoDAO entity = session.get(CatalogInfoDAO.class, id);
          assertThatThrownBy(
                  () ->
                      RepositoryUtils.updateByKey(
                          session,
                          entity,
                          Map.of("name", "renamed"),
                          Map.of("comment", "x"),
                          NOT_FOUND))
              .isInstanceOfSatisfying(
                  BaseException.class,
                  e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.CATALOG_NOT_FOUND));
          assertThatThrownBy(
                  () ->
                      RepositoryUtils.deleteByKey(
                          session, entity, Map.of("name", "renamed"), NOT_FOUND))
              .isInstanceOfSatisfying(
                  BaseException.class,
                  e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.CATALOG_NOT_FOUND));
          return null;
        });
    assertThat(findCatalog(id).getComment()).isEqualTo("c");

    inTransaction(
        session -> {
          CatalogInfoDAO entity = session.get(CatalogInfoDAO.class, id);
          RepositoryUtils.deleteByKey(session, entity, Map.of("name", "by_key"), NOT_FOUND);
          assertThat(session.contains(entity)).isFalse();
          return null;
        });
    assertThat(findCatalog(id)).isNull();
  }
}
