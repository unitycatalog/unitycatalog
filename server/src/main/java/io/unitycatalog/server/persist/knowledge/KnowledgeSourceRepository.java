package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.TransactionRollbackException;
import io.unitycatalog.server.model.KnowledgeSource;
import io.unitycatalog.server.model.ListKnowledgeSourcesResponse;
import io.unitycatalog.server.model.SyncRun;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.KnowledgeSourceDAO;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.knowledge.KnowledgePageToken;
import io.unitycatalog.server.service.knowledge.KnowledgeTimes;
import io.unitycatalog.server.utils.IdentityUtils;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.exception.ConstraintViolationException;

/** Persists knowledge sources. Sources are listed in ascending (create_time, id) order. */
public class KnowledgeSourceRepository {
  private static final String NAME_PREFIX = "sources/";
  private static final String LIST_OPERATION = "listKnowledgeSources";
  private static final int MAX_CREATE_ATTEMPTS = 3;
  private static final KnowledgeIndexRepository INDEX_REPOSITORY = new KnowledgeIndexRepository();

  private final Repositories repositories;
  private final SessionFactory sessionFactory;

  public KnowledgeSourceRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  /** The NOT_FOUND error for a source that does not exist, named by the id the caller sent. */
  public static BaseException notFound(String sourceId) {
    return new BaseException(
        ErrorCode.NOT_FOUND, "Knowledge source not found: " + NAME_PREFIX + sourceId);
  }

  /**
   * Creates a source owned by {@code ownerId}. With a {@code requestId}, a repeated create by the
   * same requester returns the existing source, and one by another requester fails with
   * ALREADY_EXISTS.
   */
  public KnowledgeSource create(KnowledgeSource body, String ownerId, Optional<UUID> requestId) {
    for (int attempt = 1; ; attempt++) {
      try {
        return TransactionManager.executeWithTransaction(
            sessionFactory,
            session -> createOrReplay(session, body, ownerId, requestId),
            "Failed to create knowledge source",
            /* readOnly= */ false,
            Optional.of(Connection.TRANSACTION_READ_COMMITTED));
      } catch (LostCreateRace race) {
        if (attempt == MAX_CREATE_ATTEMPTS) {
          throw new BaseException(
              ErrorCode.ABORTED, "Knowledge source create conflicted; retry the request", race);
        }
      }
    }
  }

  /**
   * Returns the source with its latest run. When authorization is enabled, the service restricts
   * source reads to administrators.
   *
   * @throws BaseException NOT_FOUND if the source doesn't exist
   */
  public KnowledgeSource get(UUID sourceId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          KnowledgeSourceDAO dao = findOrThrow(session, sourceId);
          return toKnowledgeSource(session, dao)
              .latestRun(SyncRunRows.latestRuns(session, List.of(sourceId)).get(sourceId));
        },
        "Failed to get knowledge source",
        /* readOnly= */ true);
  }

  /** Lists one page of sources in creation order. */
  public ListKnowledgeSourcesResponse list(int pageSize, Optional<String> pageToken) {
    String scope =
        KnowledgePageToken.scope(
            String.valueOf(IdentityUtils.findPrincipalEmailAddress()), LIST_OPERATION);
    Optional<Position> position = pageToken.map(token -> Position.parse(token, scope));
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> listPage(session, pageSize, position, scope),
        "Failed to list knowledge sources",
        true);
  }

  /**
   * Applies the fields in {@code mask} from {@code patch} to the source. A masked field absent from
   * {@code patch} is cleared, so {@code display_name} must be set when it is masked.
   */
  public KnowledgeSource update(UUID sourceId, KnowledgeSource patch, Set<String> mask) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          KnowledgeSourceDAO dao = findOrThrow(session, sourceId);
          if (mask.contains("display_name")) {
            dao.setDisplayName(patch.getDisplayName());
          }
          if (mask.contains("description")) {
            dao.setDescription(patch.getDescription());
          }
          dao.setUpdateTime(new Date());
          return toKnowledgeSource(session, dao)
              .latestRun(SyncRunRows.latestRuns(session, List.of(sourceId)).get(sourceId));
        },
        "Failed to update knowledge source",
        /* readOnly= */ false);
  }

  /**
   * Deletes the source with its runs, keys, snippets and their links and terms. See {@link
   * #deleteSource}.
   */
  public void delete(UUID sourceId) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          deleteSource(session, sourceId);
          return null;
        },
        "Failed to delete knowledge source",
        /* readOnly= */ false,
        // Lock-then-read must run at READ COMMITTED, so the reads after the run locks see the
        // merges committed while they waited (see RepositoryUtils.getForUpdateByName).
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /** Locks each run of the source, in run id order, so deletes lock runs in one order. */
  private static void lockRuns(Session session, UUID sourceId) {
    List<UUID> runIds =
        session
            .createSelectionQuery(
                "select id from SyncRunDAO where sourceId = :sourceId order by runId", UUID.class)
            .setParameter("sourceId", sourceId)
            .getResultList();
    for (UUID runId : runIds) {
      RepositoryUtils.lockByKey(
          session,
          SyncRunDAO.class,
          runId,
          Map.of("sourceId", sourceId),
          "sources/" + sourceId,
          () -> notFound(sourceId.toString()));
    }
  }

  /**
   * Deletes a source with its runs, keys, snippets and their links and terms, inside the caller's
   * transaction, which must run at READ COMMITTED. Bulk HQL does not touch the session, so nothing
   * is read from it after the deletes.
   *
   * <p>Locks run in one order, the source row, then its runs, then the keys and snippets, which
   * matches start (source, then run) and finish and merge (run, then keys and snippets). A start or
   * a finish that waited on the source or a run finds it gone and fails with NOT_FOUND.
   *
   * @throws BaseException NOT_FOUND if the source doesn't exist
   */
  public static void deleteSource(Session session, UUID sourceId) {
    lockSourceAndRuns(session, sourceId, () -> notFound(sourceId.toString()));
    deleteLockedSourceRows(session, sourceId);
  }

  /**
   * Deletes a source as {@link #deleteSource} does, but a source another transaction already
   * deleted is a no-op. A domain's force delete uses it.
   */
  public static void deleteSourceRows(Session session, UUID sourceId) {
    try {
      lockSourceAndRuns(session, sourceId, SourceGone::new);
    } catch (SourceGone e) {
      return;
    }
    deleteLockedSourceRows(session, sourceId);
  }

  private static void lockSourceAndRuns(
      Session session, UUID sourceId, Supplier<BaseException> notFound) {
    RepositoryUtils.lockByKey(
        session, KnowledgeSourceDAO.class, sourceId, Map.of(), "sources/" + sourceId, notFound);
    lockRuns(session, sourceId);
  }

  private static void deleteLockedSourceRows(Session session, UUID sourceId) {
    List<UUID> snippetIds =
        session
            .createSelectionQuery(
                "select id from SnippetDAO where sourceId = :sourceId", UUID.class)
            .setParameter("sourceId", sourceId)
            .getResultList();
    snippetIds.forEach(snippetId -> INDEX_REPOSITORY.deleteSnippet(session, snippetId));
    deleteBySourceId(session, "SyncKeyDAO", sourceId);
    deleteBySourceId(session, "SyncRunDAO", sourceId);
    session
        .createMutationQuery("delete from KnowledgeSourceDAO where id = :id")
        .setParameter("id", sourceId)
        .executeUpdate();
  }

  /** Signals, inside {@link #deleteSourceRows}, that the source is already gone. */
  private static final class SourceGone extends BaseException {
    SourceGone() {
      super(ErrorCode.NOT_FOUND, "Knowledge source already deleted");
    }
  }

  private static void deleteBySourceId(Session session, String entity, UUID sourceId) {
    session
        .createMutationQuery("delete from " + entity + " where sourceId = :sourceId")
        .setParameter("sourceId", sourceId)
        .executeUpdate();
  }

  private KnowledgeSource createOrReplay(
      Session session, KnowledgeSource body, String ownerId, Optional<UUID> requestId) {
    if (requestId.isPresent()) {
      Optional<KnowledgeSourceDAO> existing = findByRequestId(session, requestId.get());
      if (existing.isPresent()) {
        return replay(session, existing.get(), ownerId);
      }
    }
    KnowledgeSourceDAO dao = newDao(body, ownerId, requestId);
    session.persist(dao);
    try {
      // The insert must run here, so a request_id that a concurrent create has just committed
      // surfaces as a constraint violation inside this attempt.
      session.flush();
    } catch (ConstraintViolationException e) {
      if (requestId.isEmpty()) {
        throw e;
      }
      throw new LostCreateRace();
    }
    return toKnowledgeSource(session, dao);
  }

  private static KnowledgeSource replay(
      Session session, KnowledgeSourceDAO existing, String requester) {
    if (!Objects.equals(existing.getCreateRequester(), requester)) {
      throw new BaseException(
          ErrorCode.ALREADY_EXISTS,
          "request_id was already used to create a knowledge source by another requester");
    }
    return toKnowledgeSource(session, existing);
  }

  private static Optional<KnowledgeSourceDAO> findByRequestId(Session session, UUID requestId) {
    return session
        .createSelectionQuery(
            "from KnowledgeSourceDAO where createRequestId = :requestId", KnowledgeSourceDAO.class)
        .setParameter("requestId", requestId)
        .getResultList()
        .stream()
        .findFirst();
  }

  private static KnowledgeSourceDAO newDao(
      KnowledgeSource body, String ownerId, Optional<UUID> requestId) {
    Date now = new Date();
    return KnowledgeSourceDAO.builder()
        .id(UUID.randomUUID())
        .displayName(body.getDisplayName())
        .description(body.getDescription())
        .createRequestId(requestId.orElse(null))
        .createRequester(ownerId)
        .createTime(now)
        .updateTime(now)
        .build();
  }

  private ListKnowledgeSourcesResponse listPage(
      Session session, int pageSize, Optional<Position> position, String scope) {
    List<String> clauses = new ArrayList<>();
    if (position.isPresent()) {
      clauses.add("(createTime > :time or (createTime = :time and id > :id))");
    }
    String where = clauses.isEmpty() ? "" : " where " + String.join(" and ", clauses);
    var query =
        session.createSelectionQuery(
            "from KnowledgeSourceDAO" + where + " order by createTime asc, id asc",
            KnowledgeSourceDAO.class);
    position.ifPresent(p -> query.setParameter("time", p.createTime()).setParameter("id", p.id()));
    // One extra row tells whether a next page exists.
    List<KnowledgeSourceDAO> rows = query.setMaxResults(pageSize + 1).getResultList();
    boolean hasNext = rows.size() > pageSize;
    List<KnowledgeSourceDAO> page = rows.subList(0, Math.min(rows.size(), pageSize));
    Map<UUID, SyncRun> latestRuns =
        SyncRunRows.latestRuns(session, page.stream().map(KnowledgeSourceDAO::getId).toList());
    List<KnowledgeSource> sources = new ArrayList<>();
    for (KnowledgeSourceDAO dao : page) {
      sources.add(toKnowledgeSource(session, dao).latestRun(latestRuns.get(dao.getId())));
    }
    String nextPageToken = null;
    if (hasNext) {
      KnowledgeSourceDAO last = rows.get(pageSize - 1);
      nextPageToken =
          KnowledgePageToken.encode(
              scope, List.of(KnowledgeTimes.format(last.getCreateTime()), last.getId().toString()));
    }
    return new ListKnowledgeSourcesResponse().sources(sources).nextPageToken(nextPageToken);
  }

  private static KnowledgeSourceDAO findOrThrow(Session session, UUID sourceId) {
    KnowledgeSourceDAO dao = session.find(KnowledgeSourceDAO.class, sourceId);
    if (dao == null) {
      throw notFound(sourceId.toString());
    }
    return dao;
  }

  private static KnowledgeSource toKnowledgeSource(Session session, KnowledgeSourceDAO dao) {
    return new KnowledgeSource()
        .name(NAME_PREFIX + dao.getId())
        .displayName(dao.getDisplayName())
        .description(dao.getDescription())
        .createTime(KnowledgeTimes.format(dao.getCreateTime()))
        .updateTime(KnowledgeTimes.format(dao.getUpdateTime()));
  }

  /** Signals that a concurrent create committed the same request_id first. */
  private static final class LostCreateRace extends TransactionRollbackException {}

  /** A page position: the create time and id of the last source on the previous page. */
  private record Position(Date createTime, UUID id) {
    static Position parse(String token, String scope) {
      List<String> parts = KnowledgePageToken.decode(token, scope);
      if (parts.size() != 2) {
        throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token");
      }
      try {
        return new Position(KnowledgeTimes.parse(parts.get(0)), UUID.fromString(parts.get(1)));
      } catch (IllegalArgumentException e) {
        throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token", e);
      }
    }
  }
}
