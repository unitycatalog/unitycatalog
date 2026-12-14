package io.unitycatalog.server.service.sharing;

import io.opensharing.Transactions;
import jakarta.persistence.EntityManager;
import java.util.function.Function;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;

/**
 * Runs OpenSharing's store work in Hibernate sessions of Unity Catalog's session factory, the way
 * UC's own repositories do. Not built on {@code TransactionManager.executeWithTransaction}, which
 * opens a transaction of its own on every call, and commits one marked rollback-only without saying
 * that it rolled back.
 *
 * <p>Work started while the calling thread is already in one of these transactions joins it, so a
 * caller can run several OpenSharing calls and its own steps as one unit: all of it commits, or
 * none of it does. A failure of joined work marks the transaction rollback-only, so it still rolls
 * back when the outer work catches the failure.
 */
public final class HibernateTransactions implements Transactions {

  private final SessionFactory sessionFactory;
  private final ThreadLocal<Session> current = new ThreadLocal<>();

  public HibernateTransactions(SessionFactory sessionFactory) {
    this.sessionFactory = sessionFactory;
  }

  @Override
  public <T> T inTransaction(boolean readOnly, Function<EntityManager, T> work) {
    Session joined = current.get();
    if (joined != null) {
      // A read-only session doesn't flush the changes made to its entities.
      if (!readOnly && joined.isDefaultReadOnly()) {
        throw new IllegalStateException("a write cannot join a read-only transaction");
      }
      try {
        return work.apply(joined);
      } catch (RuntimeException e) {
        try {
          Transaction outer = joined.getTransaction();
          if (outer.isActive()) {
            outer.setRollbackOnly();
          }
        } catch (RuntimeException markingFailure) {
          e.addSuppressed(markingFailure);
        }
        throw e;
      }
    }
    try (Session session = sessionFactory.openSession()) {
      session.setDefaultReadOnly(readOnly);
      Transaction tx = session.beginTransaction();
      current.set(session);
      try {
        T result = work.apply(session);
        // Hibernate's own transactions roll back a rollback-only commit without saying so.
        if (tx.getRollbackOnly()) {
          throw new IllegalStateException("the transaction was marked for rollback only");
        }
        tx.commit();
        return result;
      } catch (RuntimeException e) {
        try {
          if (tx.isActive()) {
            tx.rollback();
          }
        } catch (RuntimeException rollbackFailure) {
          e.addSuppressed(rollbackFailure);
        }
        throw e;
      } finally {
        current.remove();
      }
    }
  }
}
