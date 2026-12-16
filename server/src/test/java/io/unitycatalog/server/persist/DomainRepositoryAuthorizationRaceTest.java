package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateDomain;
import io.unitycatalog.server.model.UpdateDomain;
import io.unitycatalog.server.persist.dao.DomainDAO;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;

class DomainRepositoryAuthorizationRaceTest {
  @TempDatabase private TestDatabase database;

  @Test
  void oldAuthorizedUuidCannotMutateReplacementDomain() {
    var repositories =
        new Repositories(database.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    var domains = repositories.getDomainRepository();
    domains.create("finance", new CreateDomain().tagKey("old"));
    UUID oldId = domains.readableUuid("finance").orElseThrow();
    domains.delete("finance", oldId, false);
    domains.create("finance", new CreateDomain().tagKey("new"));
    assertThat(domains.readableUuid("finance"))
        .hasValueSatisfying(id -> assertThat(id).isNotEqualTo(oldId));
    assertThatThrownBy(
            () ->
                domains.update(
                    "finance", oldId, new UpdateDomain().subtitle("no"), Set.of("subtitle")))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
    assertThatThrownBy(() -> domains.delete("finance", oldId, false))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
    assertThat(domains.get("finance"))
        .hasValueSatisfying(
            domain -> {
              assertThat(domain.getTagKey()).isEqualTo("new");
              assertThat(domain.getSubtitle()).isNull();
            });
  }

  @Test
  void domainThatBecomesDraftIsNoLongerMutableByNonAdmin() {
    var repositories =
        new Repositories(database.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    var domains = repositories.getDomainRepository();
    domains.create("finance", new CreateDomain().tagKey("finance"));
    UUID id = domains.readableUuid("finance").orElseThrow();
    domains.update("finance", id, new UpdateDomain().draft(true), Set.of("draft"));
    assertThatThrownBy(
            () ->
                domains.update(
                    "finance", id, new UpdateDomain().subtitle("no"), Set.of("subtitle")))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
    assertThatThrownBy(() -> domains.delete("finance", id, false))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
    var context = ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/"));
    context.setAttr(IdentityUtils.METASTORE_ADMIN_ATTR, true);
    try (var ignored = context.push()) {
      assertThat(
              domains
                  .update("finance", id, new UpdateDomain().subtitle("admin"), Set.of("subtitle"))
                  .getSubtitle())
          .isEqualTo("admin");
    }
  }

  @Test
  void shortDraftTransitionBlocksThenRejectsMutation() throws Exception {
    var domains = newDomains();
    domains.create("finance", new CreateDomain().tagKey("finance"));
    UUID id = domains.readableUuid("finance").orElseThrow();
    var executor = Executors.newSingleThreadExecutor();
    try (Session session = database.sessionFactory().openSession()) {
      var transaction = session.beginTransaction();
      domains.lockDomains(session);
      session.find(DomainDAO.class, id).setDraft(true);
      var started = new CountDownLatch(1);
      var result =
          executor.submit(
              () -> {
                started.countDown();
                return org.assertj.core.api.Assertions.catchThrowable(
                    () ->
                        domains.update(
                            "finance", id, new UpdateDomain().subtitle("no"), Set.of("subtitle")));
              });
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(() -> result.get(500, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      transaction.commit();
      assertThat(result.get(30, TimeUnit.SECONDS))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
      assertDraftUnchanged(id);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void longDraftTransitionReturnsUnavailableWithoutMutation() throws Exception {
    var domains = newDomains();
    domains.create("finance", new CreateDomain().tagKey("finance"));
    UUID id = domains.readableUuid("finance").orElseThrow();
    var executor = Executors.newSingleThreadExecutor();
    try (Session session = database.sessionFactory().openSession()) {
      var transaction = session.beginTransaction();
      domains.lockDomains(session);
      session.find(DomainDAO.class, id).setDraft(true);
      var started = new CountDownLatch(1);
      var result =
          executor.submit(
              () -> {
                started.countDown();
                return org.assertj.core.api.Assertions.catchThrowable(
                    () ->
                        domains.update(
                            "finance", id, new UpdateDomain().subtitle("no"), Set.of("subtitle")));
              });
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(result.get(15, TimeUnit.SECONDS))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      transaction.commit();
      assertDraftUnchanged(id);
    } finally {
      executor.shutdownNow();
    }
  }

  private DomainRepository newDomains() {
    var repositories =
        new Repositories(database.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    return repositories.getDomainRepository();
  }

  private void assertDraftUnchanged(UUID id) {
    try (Session session = database.sessionFactory().openSession()) {
      DomainDAO domain = session.find(DomainDAO.class, id);
      assertThat(domain.isDraft()).isTrue();
      assertThat(domain.getSubtitle()).isNull();
    }
  }
}
