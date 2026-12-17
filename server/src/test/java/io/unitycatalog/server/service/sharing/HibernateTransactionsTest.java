package io.unitycatalog.server.service.sharing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.opensharing.share.ShareEntity;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import jakarta.persistence.EntityManager;
import java.sql.Connection;
import java.util.List;
import java.util.UUID;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Each check reads what was stored back in a transaction of its own. */
public class HibernateTransactionsTest {

  @TempDatabase TestDatabase db;

  private HibernateTransactions transactions;

  @BeforeEach
  void setUp() {
    transactions =
        new HibernateTransactions(db.openSharingHibernateConfigurator().getSessionFactory());
  }

  @Test
  void commitsTheWork() {
    UUID id = transactions.inTransaction(false, em -> persistShare(em, "sales"));

    assertThat(storedName(id)).isEqualTo("sales");
  }

  @Test
  void rollsBackWhenTheWorkFails() {
    IllegalStateException failure = new IllegalStateException("work failed");

    assertThatThrownBy(
            () ->
                transactions.inTransaction(
                    false,
                    em -> {
                      persistShare(em, "sales");
                      throw failure;
                    }))
        .isSameAs(failure);
    assertThat(storedNames()).isEmpty();
  }

  @Test
  void nestedWorkJoinsTheOuterTransaction() {
    UUID id =
        transactions.inTransaction(
            false,
            outer -> {
              UUID created = persistShare(outer, "sales");
              // The inner work sees the outer's change before it is committed.
              transactions.inTransaction(
                  false, inner -> inner.find(ShareEntity.class, created).getName());
              return created;
            });

    assertThat(storedName(id)).isEqualTo("sales");
  }

  @Test
  void failureInNestedWorkRollsBackTheOuterWork() {
    assertThatThrownBy(
            () ->
                transactions.inTransaction(
                    false,
                    outer -> {
                      persistShare(outer, "sales");
                      return transactions.inTransaction(
                          false,
                          inner -> {
                            persistShare(inner, "marketing");
                            throw new IllegalStateException("inner work failed");
                          });
                    }))
        .hasMessage("inner work failed");
    assertThat(storedNames()).isEmpty();
  }

  /** The outer work can't commit the partial writes of joined work by catching its failure. */
  @Test
  void failureOfJoinedWorkRollsBackAnOuterWorkThatCatchesIt() {
    assertThatThrownBy(
            () ->
                transactions.inTransaction(
                    false,
                    outer -> {
                      persistShare(outer, "sales");
                      try {
                        transactions.inTransaction(
                            false,
                            inner -> {
                              persistShare(inner, "marketing");
                              throw new IllegalStateException("inner work failed");
                            });
                      } catch (IllegalStateException e) {
                        // The outer work goes on as if nothing happened.
                      }
                      return null;
                    }))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("rollback only");
    assertThat(storedNames()).isEmpty();
  }

  @Test
  void runsNewWorkAfterAFailure() {
    assertThatThrownBy(
        () ->
            transactions.inTransaction(
                false,
                em -> {
                  throw new IllegalStateException("work failed");
                }));

    // The failed transaction's session is no longer joined.
    UUID id = transactions.inTransaction(false, em -> persistShare(em, "sales"));
    assertThat(storedName(id)).isEqualTo("sales");
  }

  @Test
  void writeCannotJoinAReadOnlyTransaction() {
    UUID id = transactions.inTransaction(false, em -> persistShare(em, "sales"));

    assertThatThrownBy(
            () ->
                transactions.inTransaction(
                    true,
                    outer ->
                        transactions.inTransaction(
                            false,
                            inner -> {
                              inner.find(ShareEntity.class, id).setComment("changed");
                              return null;
                            })))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("read-only");
    assertThat(storedComment(id)).isNull();
  }

  @Test
  void readJoinsAWriteTransaction() {
    UUID id = transactions.inTransaction(false, em -> persistShare(em, "sales"));

    transactions.inTransaction(
        false,
        outer -> {
          outer.find(ShareEntity.class, id).setComment("changed");
          return transactions.inTransaction(
              true, inner -> inner.find(ShareEntity.class, id).getComment());
        });

    assertThat(storedComment(id)).isEqualTo("changed");
  }

  @Test
  void refusesToReportARollbackOnlyTransactionAsCommitted() {
    assertThatThrownBy(
            () ->
                transactions.inTransaction(
                    false,
                    em -> {
                      persistShare(em, "sales");
                      em.getTransaction().setRollbackOnly();
                      return null;
                    }))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("rollback only");
    assertThat(storedNames()).isEmpty();
  }

  @Test
  void runsTheWorkAtTheIsolationLevelGiven() {
    int usual = transactions.inTransaction(true, HibernateTransactionsTest::isolationLevel);
    assertThat(usual).isNotEqualTo(Connection.TRANSACTION_SERIALIZABLE);

    UUID id =
        transactions.inTransaction(
            false,
            Connection.TRANSACTION_SERIALIZABLE,
            em -> {
              assertThat(isolationLevel(em)).isEqualTo(Connection.TRANSACTION_SERIALIZABLE);
              return persistShare(em, "sales");
            });

    assertThat(storedName(id)).isEqualTo("sales");
    // The level was that transaction's alone.
    assertThat(transactions.inTransaction(true, HibernateTransactionsTest::isolationLevel))
        .isEqualTo(usual);
  }

  /** Setting a level ends the transaction a connection is in, and with it the outer work. */
  @Test
  void workAtAnIsolationLevelCannotJoinATransaction() {
    UUID id =
        transactions.inTransaction(
            false,
            outer -> {
              UUID created = persistShare(outer, "sales");
              assertThatThrownBy(
                      () ->
                          transactions.inTransaction(
                              false, Connection.TRANSACTION_SERIALIZABLE, inner -> null))
                  .isInstanceOf(IllegalStateException.class)
                  .hasMessageContaining("cannot join");
              return created;
            });

    assertThat(storedName(id)).isEqualTo("sales");
  }

  /** Mocked because a real database's rollback doesn't fail on demand. */
  @Test
  void keepsTheWorksFailureWhenTheRollbackFailsToo() {
    SessionFactory sessionFactory = mock(SessionFactory.class);
    Session session = mock(Session.class);
    Transaction tx = mock(Transaction.class);
    when(sessionFactory.openSession()).thenReturn(session);
    when(session.beginTransaction()).thenReturn(tx);
    when(tx.isActive()).thenReturn(true);
    IllegalStateException rollbackFailure = new IllegalStateException("rollback failed");
    doThrow(rollbackFailure).when(tx).rollback();
    IllegalStateException failure = new IllegalStateException("work failed");

    assertThatThrownBy(
            () ->
                new HibernateTransactions(sessionFactory)
                    .inTransaction(
                        false,
                        em -> {
                          throw failure;
                        }))
        .isSameAs(failure)
        .hasSuppressedException(rollbackFailure);
  }

  /** Mocked because a real transaction can't be made to fail on demand. */
  @Test
  void keepsJoinedWorksFailureWhenMarkingTheTransactionFails() {
    SessionFactory sessionFactory = mock(SessionFactory.class);
    Session session = mock(Session.class);
    Transaction tx = mock(Transaction.class);
    when(sessionFactory.openSession()).thenReturn(session);
    when(session.beginTransaction()).thenReturn(tx);
    when(session.getTransaction()).thenReturn(tx);
    when(tx.isActive()).thenReturn(true);
    IllegalStateException markingFailure = new IllegalStateException("connection broken");
    doThrow(markingFailure).when(tx).setRollbackOnly();
    IllegalStateException failure = new IllegalStateException("inner work failed");
    HibernateTransactions mocked = new HibernateTransactions(sessionFactory);

    assertThatThrownBy(
            () ->
                mocked.inTransaction(
                    false,
                    outer ->
                        mocked.inTransaction(
                            false,
                            inner -> {
                              throw failure;
                            })))
        .isSameAs(failure)
        .hasSuppressedException(markingFailure);
  }

  private static UUID persistShare(EntityManager em, String name) {
    ShareEntity share = new ShareEntity();
    share.setName(name);
    share.setOwnerId("owner");
    em.persist(share);
    return share.getId();
  }

  private static int isolationLevel(EntityManager em) {
    return em.unwrap(Session.class).doReturningWork(Connection::getTransactionIsolation);
  }

  private String storedName(UUID id) {
    return transactions.inTransaction(true, em -> em.find(ShareEntity.class, id).getName());
  }

  private String storedComment(UUID id) {
    return transactions.inTransaction(true, em -> em.find(ShareEntity.class, id).getComment());
  }

  private List<String> storedNames() {
    return transactions.inTransaction(
        true,
        em -> em.createQuery("select s.name from ShareEntity s", String.class).getResultList());
  }
}
