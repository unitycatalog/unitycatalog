package io.unitycatalog.server.persist.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.StorageExceptions;
import io.unitycatalog.server.exception.TransactionRollbackException;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Optional;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.hibernate.dialect.Dialect;
import org.hibernate.dialect.H2Dialect;
import org.hibernate.dialect.PostgreSQLDialect;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utility class for managing database transactions. */
public class TransactionManager {
  private static final Logger LOGGER = LoggerFactory.getLogger(TransactionManager.class);

  /**
   * Functional interface for database operations that return a result.
   *
   * @param <R> the result type
   */
  @FunctionalInterface
  public interface DatabaseOperation<R> {
    R execute(Session session) throws Exception;
  }

  /**
   * Executes a database operation with transaction management.
   *
   * @param sessionFactory the Hibernate session factory
   * @param operation the database operation to execute
   * @param errorMessage the error message to use if the operation fails
   * @param readOnly whether the session should be read-only
   * @param <R> the result type
   * @return the result of the operation
   */
  public static <R> R executeWithTransaction(
      SessionFactory sessionFactory,
      DatabaseOperation<R> operation,
      String errorMessage,
      boolean readOnly) {
    return executeWithTransaction(
        sessionFactory, operation, errorMessage, readOnly, Optional.empty());
  }

  /**
   * The isolation level at which every read of a transaction comes from one snapshot, including
   * rows first read after another transaction changed them: REPEATABLE READ on PostgreSQL and
   * MySQL, and SERIALIZABLE on H2, whose REPEATABLE READ keeps only the rows already read.
   *
   * @param sessionFactory the session factory of the database
   * @return the isolation level, a {@link Connection} constant
   */
  public static int snapshotIsolation(SessionFactory sessionFactory) {
    return dialect(sessionFactory) instanceof H2Dialect
        ? Connection.TRANSACTION_SERIALIZABLE
        : Connection.TRANSACTION_REPEATABLE_READ;
  }

  private static Dialect dialect(SessionFactory sessionFactory) {
    return sessionFactory.unwrap(SessionFactoryImplementor.class).getJdbcServices().getDialect();
  }

  /**
   * Rolls back any implicit transaction and sets the isolation of the next one. Call before
   * starting a transaction or changing data. Later transactions keep the connection's own level: on
   * PostgreSQL only the next transaction changes, elsewhere the pool restores the level when the
   * connection returns.
   */
  public static void setIsolationLevel(Session session, int isolationLevel) {
    // Without autocommit, a pooled connection may carry an open implicit transaction. H2 applies
    // the isolation change to the NEXT transaction, so that transaction must end first.
    session.doWork(
        connection -> {
          boolean autoCommit = connection.getAutoCommit();
          if (!autoCommit) {
            connection.rollback();
          }
          if (autoCommit || !(dialect(session.getSessionFactory()) instanceof PostgreSQLDialect)) {
            connection.setTransactionIsolation(isolationLevel);
            return;
          }
          // The driver's setTransactionIsolation changes the default of the database session. A
          // pooler in transaction mode may run the transaction itself on another session, and
          // gives the changed one to other clients. This statement instead opens the transaction
          // it applies to, which Hibernate then continues.
          try (Statement statement = connection.createStatement()) {
            statement.execute("SET TRANSACTION ISOLATION LEVEL " + sqlName(isolationLevel));
          }
        });
  }

  private static String sqlName(int isolationLevel) {
    return switch (isolationLevel) {
      case Connection.TRANSACTION_READ_COMMITTED -> "READ COMMITTED";
      case Connection.TRANSACTION_REPEATABLE_READ -> "REPEATABLE READ";
      case Connection.TRANSACTION_SERIALIZABLE -> "SERIALIZABLE";
      default ->
          throw new IllegalArgumentException("Unsupported isolation level: " + isolationLevel);
    };
  }

  /**
   * Executes a database operation with transaction management and optional custom isolation level.
   *
   * <p>A failure to set the isolation level or begin the transaction is thrown as-is, as is a
   * failure to close the session after a commit. A failed rollback is added as suppressed to the
   * operation's error, and a failed session close to the exception thrown. When that exception is a
   * 4xx or a {@link TransactionRollbackException}, which the error handler does not log, it is
   * logged as a warning with these failures.
   *
   * <p>A {@link BaseException} with a 4xx status means nothing was committed: it comes only from
   * the operation or from a database error that {@link DatabaseErrors} maps, both raised before or
   * during the commit, never after it. Callers rely on this to undo the side effects of a rejected
   * write, so a failure whose commit outcome is unknown must not be mapped to a 4xx.
   *
   * @param sessionFactory the Hibernate session factory
   * @param operation the database operation to execute
   * @param errorMessage the error message to use if the operation fails
   * @param readOnly whether the session should be read-only
   * @param isolationLevel optional transaction isolation level (e.g.,
   *     Connection.TRANSACTION_REPEATABLE_READ). If present, it applies to this transaction only.
   * @param <R> the result type
   * @return the result of the operation
   * @throws BaseException if the operation or the commit fails: a {@link BaseException} is rethrown
   *     as-is, and any other exception is wrapped with the code from {@link DatabaseErrors} ({@code
   *     INTERNAL} by default) with it as the cause.
   * @throws TransactionRollbackException rethrown as-is once its rollback succeeds; if the rollback
   *     fails, it is wrapped as {@code INTERNAL} instead.
   */
  public static <R> R executeWithTransaction(
      SessionFactory sessionFactory,
      DatabaseOperation<R> operation,
      String errorMessage,
      boolean readOnly,
      Optional<Integer> isolationLevel) {
    try (Session session = sessionFactory.openSession()) {
      if (readOnly) {
        session.setDefaultReadOnly(true);
      }

      if (isolationLevel.isPresent()) {
        setIsolationLevel(session, isolationLevel.get());
      }

      Transaction tx = session.beginTransaction();
      try {
        R result = operation.execute(session);
        tx.commit();
        return result;
      } catch (Exception e) {
        throw rollBack(sessionFactory, tx, e, errorMessage);
      }
    } catch (RuntimeException e) {
      warnIfCleanupFailureIsUnlogged(e, errorMessage);
      throw e;
    }
  }

  /**
   * Logs the rollback or close failures suppressed on {@code e} when nothing else logs them: the
   * error handler logs only a 5xx, and the caller takes a signal as a normal outcome. A wrapped
   * database error carries its rollback failure on the cause, so the cause is checked too.
   */
  private static void warnIfCleanupFailureIsUnlogged(RuntimeException e, String errorMessage) {
    boolean unlogged =
        e instanceof TransactionRollbackException
            || (e instanceof BaseException baseException
                && !baseException.getErrorCode().getHttpStatus().isServerError());
    Throwable cause = e.getCause();
    boolean hasCleanupFailure =
        e.getSuppressed().length > 0 || (cause != null && cause.getSuppressed().length > 0);
    if (unlogged && hasCleanupFailure) {
      LOGGER.warn("{}: cleanup after the transaction failed", errorMessage, e);
    }
  }

  /**
   * Rolls back {@code tx} after {@code e} and returns the exception to throw: {@code e} itself if
   * it is a {@link BaseException} or a {@link TransactionRollbackException}, otherwise an error
   * with the code from {@link DatabaseErrors} ({@code INTERNAL} by default) and {@code e} as the
   * cause. A failed rollback is added to {@code e} as suppressed, and turns a {@link
   * TransactionRollbackException} into an {@code INTERNAL} error with {@code e} as the cause.
   */
  private static RuntimeException rollBack(
      SessionFactory sessionFactory, Transaction tx, Exception e, String errorMessage) {
    try {
      tx.rollback();
    } catch (RuntimeException rollbackError) {
      e.addSuppressed(rollbackError);
      // Callers act on a signal as if its work was undone. The rollback failed, so fail as
      // INTERNAL instead.
      if (e instanceof TransactionRollbackException) {
        return new BaseException(
            ErrorCode.INTERNAL, errorMessage + ": transaction rollback failed", e);
      }
    }
    // A control-flow signal (e.g. an idempotent-replay short-circuit) is not an error: rethrow it
    // as-is, without error logging, so the caller can catch its specific type. The rollback above
    // has already undone its work.
    if (e instanceof TransactionRollbackException signal) {
      return signal;
    }
    LOGGER.debug(errorMessage, e);
    if (e instanceof BaseException baseException) {
      return baseException;
    }
    if (StorageExceptions.isStorageFailure(e)) {
      return StorageExceptions.toGeneralError(e);
    }
    ErrorCode errorCode = DatabaseErrors.errorCode(sessionFactory, e).orElse(ErrorCode.INTERNAL);
    return new BaseException(errorCode, errorMessage, e);
  }
}
