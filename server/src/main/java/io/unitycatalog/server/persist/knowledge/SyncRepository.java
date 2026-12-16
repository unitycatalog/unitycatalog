package io.unitycatalog.server.persist.knowledge;

import com.fasterxml.jackson.databind.JsonNode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.MergeKnowledgeSourceItemsResponse;
import io.unitycatalog.server.model.MergeOutcome;
import io.unitycatalog.server.model.MergeResult;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.model.SyncRun;
import io.unitycatalog.server.model.SyncRunState;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.KnowledgeSourceDAO;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.persist.dao.SyncKeyDAO;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.persist.knowledge.AssetResolver.ResolvedAsset;
import io.unitycatalog.server.persist.knowledge.MergeRequestParser.Item;
import io.unitycatalog.server.persist.knowledge.MergeRequestParser.LinkDraft;
import io.unitycatalog.server.persist.knowledge.MergeRequestParser.MergeRequest;
import io.unitycatalog.server.persist.knowledge.MergeRequestParser.SnippetDraft;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Merges items into a knowledge source's running sync run. A merge is one READ COMMITTED
 * transaction that holds the run row's lock, so it is serialized against the run's finish.
 */
public class SyncRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(SyncRepository.class);
  private static final Set<String> NEW_CONTENT_OUTCOMES =
      Set.of(MergeOutcome.CREATED.getValue(), MergeOutcome.REPLACED.getValue());

  /** A finish drops nothing unless it would drop more than this many records. */
  private static final int FAIL_SAFE_MIN_DROP = 10;

  private final SessionFactory sessionFactory;
  private final Repositories repositories;
  private final KnowledgeIndexRepository indexRepository = new KnowledgeIndexRepository();
  private final AssetResolver assetResolver = new AssetResolver();
  private final int maxMergeItems;
  private final Duration mergeTimeBudget;
  private final Duration runExpiry;
  private final double failSafeShare;

  /** The outcome of a finish: the run, and why it was refused, or null when it finished. */
  public record FinishResult(SyncRun run, String refusal) {}

  public SyncRepository(SessionFactory sessionFactory, ServerProperties serverProperties) {
    this(sessionFactory, serverProperties, null);
  }

  public SyncRepository(
      SessionFactory sessionFactory, ServerProperties serverProperties, Repositories repositories) {
    this.sessionFactory = sessionFactory;
    this.repositories = repositories;
    this.maxMergeItems = Integer.parseInt(serverProperties.get(Property.KNOWLEDGE_MAX_MERGE_ITEMS));
    this.mergeTimeBudget = serverProperties.getKnowledgeMergeTimeBudget();
    this.runExpiry = serverProperties.getKnowledgeRunExpiry();
    this.failSafeShare = serverProperties.getKnowledgeFailSafeShare();
  }

  /**
   * Starts a run for the source. The source's RUNNING run is superseded, or expired if it had no
   * merge for longer than the run expiry. The new run's id is one more than the highest run id.
   *
   * @throws BaseException NOT_FOUND for a missing source; UNAVAILABLE if the source's lock isn't
   *     acquired
   */
  public SyncRun startRun(UUID sourceId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> startIn(session, sourceId),
        "Failed to start sync run",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /** Finish a run, committing expiry or fail-safe refusals. */
  public FinishResult finishRun(UUID sourceId, long runId, boolean force) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> finishIn(session, sourceId, runId, force),
        "Failed to finish sync run",
        false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Returns the source's run with the highest run id, or empty if the source has no runs or does
   * not exist.
   */
  public Optional<SyncRun> latestRun(UUID sourceId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            Optional.ofNullable(SyncRunRows.latestRuns(session, List.of(sourceId)).get(sourceId)),
        "Failed to get latest sync run",
        /* readOnly= */ true);
  }

  /** Merges snippet items in request order. */
  public MergeKnowledgeSourceItemsResponse merge(UUID sourceId, JsonNode requestBody) {
    Instant deadline = Instant.now().plus(mergeTimeBudget);
    MergeRequest request = MergeRequestParser.parse(requestBody, maxMergeItems);
    Optional<MergeKnowledgeSourceItemsResponse> response =
        TransactionManager.executeWithTransaction(
            sessionFactory,
            session -> mergeIntoRun(session, sourceId, request, deadline),
            "Failed to merge knowledge source items",
            false,
            Optional.of(Connection.TRANSACTION_READ_COMMITTED));
    return response.orElseThrow(
        () ->
            new BaseException(
                ErrorCode.FAILED_PRECONDITION, expiredMessage(sourceId, request.runId())));
  }

  private Optional<MergeKnowledgeSourceItemsResponse> mergeIntoRun(
      Session session, UUID sourceId, MergeRequest request, Instant deadline) {
    KnowledgeSourceDAO source = session.find(KnowledgeSourceDAO.class, sourceId);
    if (source == null) {
      throw KnowledgeSourceRepository.notFound(sourceId.toString());
    }
    SyncRunDAO run = lockRun(session, sourceId, request.runId());
    Date now = new Date();
    if (isIdle(run, now)) {
      run.setState(SyncRunState.EXPIRED.getValue());
      run.setFinishTime(now);
      return Optional.empty();
    }
    run.setLastMergeTime(now);
    List<MergeResult> results = mergeItems(session, source, request, deadline);
    updateRunCounts(session, sourceId, run);
    // A canceled request has no one to read its results, so nothing it did is kept.
    CooperativeDeadline.checkRequestCancelled();
    return Optional.of(new MergeKnowledgeSourceItemsResponse().results(results));
  }

  /**
   * Locks the run row; a run that doesn't exist or isn't RUNNING fails the merge, and a run whose
   * source was deleted while the merge waited for the lock is NOT_FOUND.
   */
  private SyncRunDAO lockRun(Session session, UUID sourceId, long runId) {
    SyncRunDAO run =
        lockRunRow(
            session,
            sourceId,
            runId,
            () ->
                sourceExists(session, sourceId)
                    ? notRunning(sourceId, runId)
                    : KnowledgeSourceRepository.notFound(sourceId.toString()));
    if (!SyncRunState.RUNNING.getValue().equals(run.getState())) {
      throw notRunning(sourceId, runId);
    }
    return run;
  }

  /**
   * Locks the run row, which serializes a merge, a finish and a start against it, and returns it
   * refreshed under the lock.
   */
  private static SyncRunDAO lockRunRow(
      Session session, UUID sourceId, long runId, Supplier<BaseException> notFound) {
    UUID id =
        session
            .createSelectionQuery(
                "select id from SyncRunDAO where sourceId = :sourceId and runId = :runId",
                UUID.class)
            .setParameter("sourceId", sourceId)
            .setParameter("runId", runId)
            .getSingleResultOrNull();
    if (id == null) {
      throw notFound.get();
    }
    return RepositoryUtils.lockByKey(
        session,
        SyncRunDAO.class,
        id,
        Map.of("sourceId", sourceId),
        runName(sourceId, runId),
        notFound);
  }

  /**
   * Whether the source row is visible now. A query, not a find: the session may hold the row from
   * an earlier read, and a find returns that copy after a delete has committed.
   */
  private static boolean sourceExists(Session session, UUID sourceId) {
    return session
            .createSelectionQuery(
                "select count(*) from KnowledgeSourceDAO where id = :id", Long.class)
            .setParameter("id", sourceId)
            .getSingleResult()
        > 0;
  }

  /** Whether the run had no merge for longer than the run expiry, counting from its creation. */
  private boolean isIdle(SyncRunDAO run, Date now) {
    Date lastActivity =
        run.getLastMergeTime() != null ? run.getLastMergeTime() : run.getCreateTime();
    return Duration.between(lastActivity.toInstant(), now.toInstant()).compareTo(runExpiry) > 0;
  }

  private SyncRun startIn(Session session, UUID sourceId) {
    RepositoryUtils.lockByKey(
        session,
        KnowledgeSourceDAO.class,
        sourceId,
        Map.of(),
        "sources/" + sourceId,
        () -> KnowledgeSourceRepository.notFound(sourceId.toString()));
    Date now = new Date();
    List<UUID> runningIds =
        session
            .createSelectionQuery(
                "select id from SyncRunDAO where sourceId = :sourceId and state = :state",
                UUID.class)
            .setParameter("sourceId", sourceId)
            .setParameter("state", SyncRunState.RUNNING.getValue())
            .getResultList();
    for (UUID id : runningIds) {
      // Locked before it is changed, so a merge that holds the run finishes its write first.
      SyncRunDAO previous =
          RepositoryUtils.lockByKey(
              session,
              SyncRunDAO.class,
              id,
              Map.of("sourceId", sourceId),
              "sources/" + sourceId,
              () -> KnowledgeSourceRepository.notFound(sourceId.toString()));
      if (!SyncRunState.RUNNING.getValue().equals(previous.getState())) {
        continue;
      }
      previous.setState(
          (isIdle(previous, now) ? SyncRunState.EXPIRED : SyncRunState.SUPERSEDED).getValue());
      previous.setFinishTime(now);
    }
    Long maxRunId =
        session
            .createSelectionQuery(
                "select max(runId) from SyncRunDAO where sourceId = :sourceId", Long.class)
            .setParameter("sourceId", sourceId)
            .getSingleResultOrNull();
    SyncRunDAO run =
        SyncRunDAO.builder()
            .id(UUID.randomUUID())
            .sourceId(sourceId)
            .runId(maxRunId == null ? 1L : maxRunId + 1)
            .state(SyncRunState.RUNNING.getValue())
            .createdCount(0L)
            .replacedCount(0L)
            .unchangedCount(0L)
            .failedCount(0L)
            .droppedCount(0L)
            .createTime(now)
            .build();
    session.persist(run);
    return SyncRunRows.toSyncRun(sourceId, run);
  }

  private FinishResult finishIn(Session session, UUID sourceId, long runId, boolean force) {
    RepositoryUtils.lockByKey(
        session,
        KnowledgeSourceDAO.class,
        sourceId,
        Map.of(),
        "sources/" + sourceId,
        () -> KnowledgeSourceRepository.notFound(sourceId.toString()));
    SyncRunDAO run =
        lockRunRow(
            session,
            sourceId,
            runId,
            () ->
                sourceExists(session, sourceId)
                    ? syncRunNotFound(sourceId, runId)
                    : KnowledgeSourceRepository.notFound(sourceId.toString()));
    String state = run.getState();
    if (SyncRunState.FINISHED.getValue().equals(state)) {
      return new FinishResult(finishedRun(sourceId, run), null);
    }
    Date now = new Date();
    if (SyncRunState.RUNNING.getValue().equals(state) && isIdle(run, now)) {
      run.setState(SyncRunState.EXPIRED.getValue());
      run.setFinishTime(now);
      return refused(sourceId, run, expiredMessage(sourceId, runId));
    }
    if (!SyncRunState.RUNNING.getValue().equals(state)) {
      return refused(sourceId, run, notFinishable(sourceId, runId, state));
    }
    updateRunCounts(session, sourceId, run);
    long keys = countKeys(session, sourceId, null);
    long drop = countKeys(session, sourceId, runId);
    if (!force && drop > FAIL_SAFE_MIN_DROP && drop > failSafeShare * keys) {
      run.setState(SyncRunState.FAILED_SAFE.getValue());
      run.setFinishTime(now);
      return refused(
          sourceId,
          run,
          "Finishing would drop "
              + drop
              + " of "
              + keys
              + " records. Start a new run and finish it with force=true to drop them.");
    }
    deleteDroppedRecords(session, sourceId, runId);
    session
        .createMutationQuery(
            "delete from SyncKeyDAO where sourceId = :sourceId and lastSeenRunId < :runId")
        .setParameter("sourceId", sourceId)
        .setParameter("runId", runId)
        .executeUpdate();
    run.setDroppedCount(drop);
    run.setState(SyncRunState.FINISHED.getValue());
    run.setFinishTime(now);
    return new FinishResult(finishedRun(sourceId, run), null);
  }

  private static SyncRun finishedRun(UUID sourceId, SyncRunDAO run) {
    return SyncRunRows.toSyncRun(sourceId, run);
  }

  private static FinishResult refused(UUID sourceId, SyncRunDAO run, String message) {
    return new FinishResult(SyncRunRows.toSyncRun(sourceId, run), message);
  }

  /** Counts existing snippet keys, or just those an earlier run left behind. */
  private static long countKeys(Session session, UUID sourceId, Long runId) {
    String dropped = runId == null ? "" : " and lastSeenRunId < :runId";
    var query =
        session
            .createSelectionQuery(
                "select count(*) from SyncKeyDAO where sourceId = :sourceId and recordId is not"
                    + " null and recordType = :recordType"
                    + dropped,
                Long.class)
            .setParameter("sourceId", sourceId)
            .setParameter("recordType", SnippetRows.RECORD_TYPE);
    if (runId != null) {
      query.setParameter("runId", runId);
    }
    return query.getSingleResult();
  }

  /** Deletes dropped snippets, their links and their terms. */
  private void deleteDroppedRecords(Session session, UUID sourceId, long runId) {
    List<UUID> ids =
        session
            .createSelectionQuery(
                "select recordId from SyncKeyDAO where sourceId = :sourceId and recordId is not"
                    + " null and recordType = :recordType and lastSeenRunId < :runId",
                UUID.class)
            .setParameter("sourceId", sourceId)
            .setParameter("recordType", SnippetRows.RECORD_TYPE)
            .setParameter("runId", runId)
            .getResultList();
    ids.forEach(id -> indexRepository.deleteSnippet(session, id));
  }

  /** Refreshes the run's distinct-key outcomes after a merge or before a finish decision. */
  private static void updateRunCounts(Session session, UUID sourceId, SyncRunDAO run) {
    Map<String, Long> outcomes = outcomeCounts(session, sourceId, run.getRunId());
    run.setCreatedCount(outcomes.getOrDefault(MergeOutcome.CREATED.getValue(), 0L));
    run.setReplacedCount(outcomes.getOrDefault(MergeOutcome.REPLACED.getValue(), 0L));
    run.setUnchangedCount(outcomes.getOrDefault(MergeOutcome.UNCHANGED.getValue(), 0L));
    run.setFailedCount(outcomes.getOrDefault(MergeOutcome.FAILED.getValue(), 0L));
  }

  /** The keys the run saw, counted by their last outcome. */
  private static Map<String, Long> outcomeCounts(Session session, UUID sourceId, long runId) {
    Map<String, Long> counts = new HashMap<>();
    session
        .createSelectionQuery(
            "select lastOutcome, count(*) from SyncKeyDAO"
                + " where sourceId = :sourceId and lastSeenRunId = :runId group by lastOutcome",
            Object[].class)
        .setParameter("sourceId", sourceId)
        .setParameter("runId", runId)
        .getResultList()
        .forEach(row -> counts.put((String) row[0], (Long) row[1]));
    return counts;
  }

  private List<MergeResult> mergeItems(
      Session session, KnowledgeSourceDAO source, MergeRequest request, Instant deadline) {
    List<Item> items = request.items();
    Map<String, ResolvedAsset> assets = assetResolver.resolve(session, references(items));
    UUID metastoreId =
        repositories == null
            ? session
                .createSelectionQuery("select id from MetastoreDAO", UUID.class)
                .setMaxResults(1)
                .getSingleResult()
            : repositories.getMetastoreRepository().getMetastoreDAO(session).getId();
    String scope = metastoreId.toString();
    Map<String, SyncKeyDAO> keys = keys(session, source.getId(), items);
    List<MergeResult> results = new ArrayList<>();
    for (Item item : items) {
      if (!Instant.now().isBefore(deadline)) {
        results.add(
            new MergeResult().externalId(item.externalId()).outcome(MergeOutcome.NOT_ATTEMPTED));
        continue;
      }
      results.add(
          mergeItem(
              session, source, request.runId(), item, keys.get(item.externalId()), assets, scope));
      session.flush();
    }
    return results;
  }

  private MergeResult mergeItem(
      Session session,
      KnowledgeSourceDAO source,
      long runId,
      Item item,
      SyncKeyDAO key,
      Map<String, ResolvedAsset> assets,
      String scope) {
    BaseException failure = item.failure();
    Candidate candidate = null;
    if (failure == null) {
      try {
        candidate = candidate(source, item, assets, scope);
      } catch (BaseException e) {
        failure = e;
      }
    }
    if (failure != null) {
      if (item.isKeyed()) {
        recordOutcome(orNewKey(session, key, source, item, runId), runId, MergeOutcome.FAILED);
      }
      return new MergeResult()
          .externalId(item.externalId())
          .outcome(MergeOutcome.FAILED)
          .errorCode(failure.getErrorCode().name())
          .message(failure.getMessage());
    }
    boolean hasSnippetRecord =
        key != null
            && SnippetRows.RECORD_TYPE.equals(key.getRecordType())
            && key.getRecordId() != null;
    if (hasSnippetRecord) {
      if (isStale(key, item)) {
        recordOutcome(key, runId, MergeOutcome.STALE);
        return result(item, MergeOutcome.STALE, key);
      }
      if (Objects.equals(key.getContentHash(), candidate.snippet().getContentHash())) {
        if (item.sourceUpdateTime() != null) {
          key.setSourceUpdateTime(item.sourceUpdateTime());
          session
              .find(SnippetDAO.class, key.getRecordId())
              .setSourceUpdateTime(item.sourceUpdateTime());
        }
        recordOutcome(key, runId, MergeOutcome.UNCHANGED);
        return result(item, MergeOutcome.UNCHANGED, key);
      }
    }
    UUID replaced = hasSnippetRecord ? key.getRecordId() : null;
    Date sourceTime = item.sourceUpdateTime();
    if (sourceTime == null && key != null && SnippetRows.RECORD_TYPE.equals(key.getRecordType())) {
      sourceTime = key.getSourceUpdateTime();
    }
    candidate.snippet().setSourceUpdateTime(sourceTime);
    store(session, candidate);
    SyncKeyDAO stored = orNewKey(session, key, source, item, runId);
    stored.setRecordType(SnippetRows.RECORD_TYPE);
    stored.setRecordId(candidate.snippet().getId());
    stored.setContentHash(candidate.snippet().getContentHash());
    stored.setSourceUpdateTime(sourceTime);
    MergeOutcome outcome = replaced == null ? MergeOutcome.CREATED : MergeOutcome.REPLACED;
    recordOutcome(stored, runId, outcome);
    if (replaced != null) indexRepository.deleteSnippet(session, replaced);
    return result(item, outcome, stored);
  }

  private static Candidate candidate(
      KnowledgeSourceDAO source, Item item, Map<String, ResolvedAsset> assets, String scope) {
    SnippetDraft draft = item.snippet();
    Map<UUID, String> names = new HashMap<>();
    UUID id = UUID.randomUUID();
    List<SnippetAssetLinkDAO> rows = new ArrayList<>();
    for (LinkDraft link : draft.links()) {
      if (link.assetScopeId() != null && !scope.equals(link.assetScopeId())) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT, "asset_scope_id must equal the metastore ID");
      }
      boolean url = link.assetType() == SnippetAssetType.EXTERNAL_URL;
      ResolvedAsset asset = url ? null : assets.get(link.assetId());
      if (!url && asset == null) {
        throw new BaseException(ErrorCode.NOT_FOUND, "Asset not found: " + link.assetId());
      }
      if (asset != null) names.put(asset.id(), asset.fullName());
      rows.add(
          SnippetAssetLinkDAO.builder()
              .id(UUID.randomUUID())
              .snippetId(id)
              .position(0)
              .category(link.category().getValue())
              .assetType(link.assetType().getValue())
              .assetScopeId(scope)
              .assetUuid(url ? null : asset.id())
              .assetUrl(url ? link.assetId() : null)
              .build());
    }
    rows.sort(SnippetRows.LINK_ORDER);
    for (int pos = 0; pos < rows.size(); pos++) rows.get(pos).setPosition(pos);
    SnippetDAO snippet =
        SnippetDAO.builder()
            .id(id)
            .sourceId(source.getId())
            .externalId(item.externalId())
            .displayName(draft.displayName())
            .body(draft.body())
            .synonymsJson(SnippetRows.writeList(draft.synonyms()))
            .sourceUpdateTime(item.sourceUpdateTime())
            .createTime(new Date())
            .build();
    snippet.setContentHash(SnippetRows.contentHash(snippet, rows));
    return new Candidate(snippet, rows, names);
  }

  private void store(Session session, Candidate candidate) {
    session.persist(candidate.snippet());
    candidate.links().forEach(session::persist);
    indexRepository.indexSnippet(
        session, candidate.snippet(), candidate.links(), candidate.assetNames());
  }

  /** Whether the stored content changed at its source after the item's content did. */
  private static boolean isStale(SyncKeyDAO key, Item item) {
    return key.getSourceUpdateTime() != null
        && item.sourceUpdateTime() != null
        && key.getSourceUpdateTime().after(item.sourceUpdateTime());
  }

  /**
   * Records that the run saw the key. Within one run, UNCHANGED keeps an earlier CREATED or
   * REPLACED, so a retried merge doesn't change the run's counts.
   */
  private static void recordOutcome(SyncKeyDAO key, long runId, MergeOutcome outcome) {
    boolean keepsEarlier =
        outcome == MergeOutcome.UNCHANGED
            && key.getLastSeenRunId() == runId
            && NEW_CONTENT_OUTCOMES.contains(key.getLastOutcome());
    if (!keepsEarlier) {
      key.setLastOutcome(outcome.getValue());
    }
    key.setLastSeenRunId(runId);
  }

  /** The item's key, or a new key with no record yet. */
  private static SyncKeyDAO orNewKey(
      Session session, SyncKeyDAO key, KnowledgeSourceDAO source, Item item, long runId) {
    if (key != null) {
      return key;
    }
    SyncKeyDAO created =
        SyncKeyDAO.builder()
            .id(UUID.randomUUID())
            .sourceId(source.getId())
            .externalId(item.externalId())
            .lastSeenRunId(runId)
            .lastOutcome(MergeOutcome.FAILED.getValue())
            .build();
    session.persist(created);
    return created;
  }

  private static MergeResult result(Item item, MergeOutcome outcome, SyncKeyDAO key) {
    return new MergeResult()
        .externalId(item.externalId())
        .name(SnippetRows.name(key.getRecordId()))
        .contentHash(key.getContentHash())
        .outcome(outcome);
  }

  /** Loads keys for the items in this merge. */
  private static Map<String, SyncKeyDAO> keys(Session session, UUID sourceId, List<Item> items) {
    List<String> externalIds = items.stream().filter(Item::isKeyed).map(Item::externalId).toList();
    Map<String, SyncKeyDAO> keys = new HashMap<>();
    if (externalIds.isEmpty()) {
      return keys;
    }
    session
        .createSelectionQuery(
            "from SyncKeyDAO where sourceId = :sourceId and externalId in :externalIds",
            SyncKeyDAO.class)
        .setParameter("sourceId", sourceId)
        .setParameter("externalIds", externalIds)
        .getResultList()
        .forEach(key -> keys.put(key.getExternalId(), key));
    return keys;
  }

  private static List<SnippetAssetLink> references(List<Item> items) {
    return items.stream()
        .filter(item -> item.snippet() != null)
        .flatMap(item -> item.snippet().links().stream())
        .filter(link -> link.assetType() == SnippetAssetType.UC_TABLE)
        .map(link -> new SnippetAssetLink().assetType(link.assetType()).assetId(link.assetId()))
        .toList();
  }

  private static BaseException syncRunNotFound(UUID sourceId, long runId) {
    return new BaseException(
        ErrorCode.FAILED_PRECONDITION, "Sync run not found: " + SyncRunRows.name(sourceId, runId));
  }

  private String expiredMessage(UUID sourceId, long runId) {
    return runName(sourceId, runId)
        + " expired: it had no merge for "
        + runExpiry
        + ". Start a new run.";
  }

  private static String notFinishable(UUID sourceId, long runId, String state) {
    String reason =
        switch (SyncRunState.fromValue(state)) {
          case SUPERSEDED -> "was superseded by a newer run";
          case FAILED_SAFE -> "failed safe";
          case EXPIRED -> "expired";
          default -> "is " + state;
        };
    return runName(sourceId, runId) + " " + reason + ". Start a new run.";
  }

  private static BaseException notRunning(UUID sourceId, long runId) {
    return new BaseException(
        ErrorCode.FAILED_PRECONDITION,
        runName(sourceId, runId) + " is not running. Start a new run.");
  }

  private static String runName(UUID sourceId, long runId) {
    return "Run " + runId + " of sources/" + sourceId;
  }

  private record Candidate(
      SnippetDAO snippet, List<SnippetAssetLinkDAO> links, Map<UUID, String> assetNames) {}
}
