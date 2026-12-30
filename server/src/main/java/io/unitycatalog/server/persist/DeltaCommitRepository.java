package io.unitycatalog.server.persist;

import static java.sql.Connection.TRANSACTION_READ_COMMITTED;
import static java.sql.Connection.TRANSACTION_REPEATABLE_READ;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.TransactionRollbackException;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnInfos;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.DeltaCommit;
import io.unitycatalog.server.model.DeltaCommitInfo;
import io.unitycatalog.server.model.DeltaCommitMetadataProperties;
import io.unitycatalog.server.model.DeltaGetCommits;
import io.unitycatalog.server.model.DeltaGetCommitsResponse;
import io.unitycatalog.server.model.DeltaMetadata;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.DeltaCommitDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.delta.DeltaUniformUtils;
import io.unitycatalog.server.service.delta.UcManagedDeltaContract;
import io.unitycatalog.server.utils.ColumnUtils;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.NativeQuery;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Repository for managing Delta commits for managed Delta tables in Unity Catalog.
 *
 * <p>Backfill flags commit rows ({@link DeltaCommitDAO#isBackfilled}) rather than deleting them.
 * The <b>live commit window</b> -- what get-commits returns, and what the per-table commit limit
 * applies to -- is the unflagged rows. New rows are inserted unflagged at the top and only backfill
 * sets the flag, so the flagged rows are always one contiguous block at the bottom. The table's
 * backfilled version is therefore the highest flagged row, or the oldest row minus one if none is
 * flagged (see {@link #backfilledVersionOf}).
 *
 * <p>Flagged rows are kept for {@link #NUM_BACKFILLED_COMMITS_RETAINED} more versions, purely so
 * that a client retrying {@code add-commit} at an already-published version can be answered from
 * its file name: same name is a replay, a different name is a conflict. That answers it from the
 * database alone: no storage read, and no {@code COMMIT_STATE_UNKNOWN} when storage can't be read.
 * A retry older than the retention window still falls back to comparing the staged commit file
 * against the published one.
 *
 * <p>For example, with a retention window of 2 versions (flagged rows marked *):
 *
 * <ol>
 *   <li>commit(v1), commit(v2), commit(v3). Rows [v1, v2, v3], live [v1, v2, v3]
 *   <li>backfill(v1). Rows [v1*, v2, v3], live [v2, v3]
 *   <li>commit(v4) and backfill(v3). Rows [v1*, v2*, v3*, v4], live [v4]
 *   <li>commit(v5) and backfill(v4). Row v1 is now more than 2 versions below v4, so it is deleted.
 *       Rows [v2*, v3*, v4*, v5], live [v5]
 * </ol>
 *
 * <p>Servers before retention deleted backfilled rows and flagged only the newest one, when it was
 * itself backfilled. Both layouts that leaves behind (nothing flagged, or one flagged row below the
 * live window) already read correctly under the rule above, so no migration is needed.
 */
public class DeltaCommitRepository {

  /**
   * Thrown when a commit request is recognized as an idempotent replay of an already-accepted
   * commit, to roll the whole transaction back so nothing the request applied (the commit, and on
   * the Delta path any sibling metadata) is persisted; the commit entry point then catches it and
   * reports a no-op success.
   *
   * <p>Not a client-facing error, so it deliberately does not extend {@link BaseException}. As a
   * {@link TransactionRollbackException}, {@code TransactionManager} rolls back and rethrows it
   * as-is instead of wrapping it into an {@code INTERNAL} error; it is always caught within {@link
   * #postCommit} / {@link io.unitycatalog.server.persist.TableRepository#updateTableForDelta} and
   * never reaches the HTTP layer.
   */
  static class CommitAlreadyAcceptedException extends TransactionRollbackException {}

  /**
   * Thrown when the DB alone cannot decide whether a commit at an already-taken version is a replay
   * or a conflict, because the version fell out of the retained window (or predates it) so its
   * staged file name is no longer tracked. Rolls the transaction back (releasing the table lock) so
   * the entry point can settle it out of the transaction by comparing the incoming staged commit
   * file against the published {@code _delta_log/<version>.json} (see {@link
   * #verifyContentReplayOrThrowConflict}).
   *
   * <p>Like {@link CommitAlreadyAcceptedException} this is a {@link TransactionRollbackException},
   * not a client-facing error, and is always caught within {@link #postCommit} / {@link
   * io.unitycatalog.server.persist.TableRepository#updateTableForDelta}.
   */
  @AllArgsConstructor
  static class CommitContentCheckRequiredException extends TransactionRollbackException {
    private final NormalizedURL tableLocation;
    private final long version;
    private final String stagedFileName;
  }

  /**
   * Thrown when a backfill needs its published commit files checked before any row is flagged.
   * Rolls the current transaction back, releasing the table lock, so the entry point can HEAD the
   * range outside a transaction and then retry the write. Not a client-facing error.
   */
  @AllArgsConstructor
  static class BackfillVerificationRequiredException extends TransactionRollbackException {
    private final NormalizedURL tableLocation;
    private final long fromVersion;
    private final long toVersion;
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(DeltaCommitRepository.class);

  /**
   * The maximum number of unbackfilled commits allowed per table before backfilling is required. In
   * real life unbackfilled commits per table should remain 1 or 2 almost all the time as the client
   * should implement proactive backfilling right after committing a version. This limit exist as a
   * safety measure just in case there's a problem in client implementation, or the table is being
   * committed heavily by different clients in rare cases. TODO: turn this into a configurable
   * server property.
   */
  private static final int MAX_NUM_COMMITS_PER_TABLE = 10;

  /** Message for a uniform block sent without a commit. */
  private static final String UNIFORM_WITHOUT_COMMIT_MESSAGE =
      "Uniform metadata requires an accompanying commit.";

  /**
   * The batch size limit for commit delete operations. This limit is set to be larger than
   * MAX_NUM_COMMITS_PER_TABLE so that it should never hit this limit at all. But it serves the
   * purpose of another safety measure to avoid a huge query execution IF both the server and client
   * are not implemented correct and commits per table grow unbounded. TODO: turn this into a
   * configurable server property.
   */
  private static final int NUM_COMMITS_PER_BATCH = 20;

  /**
   * How many of the newest commit rows {@link #getNewestCommits} reads: the whole live window plus
   * the row below it, which is the highest flagged one whenever the table is within its limit.
   */
  private static final int NUM_NEWEST_COMMITS = MAX_NUM_COMMITS_PER_TABLE + 1;

  /**
   * How many versions below the latest backfilled one keep their commit row. A retry targets the
   * version its writer just committed, and Delta gives up retrying within minutes, so by then the
   * backfilled version has usually moved only a few versions on. A retry older than this still gets
   * the right answer from the content check, at the cost of one storage read. Rows stay until the
   * table's next backfill, so every table keeps up to this many, idle or not. TODO: turn this into
   * a configurable server property.
   */
  private static final long NUM_BACKFILLED_COMMITS_RETAINED = 100L;

  /**
   * Upper bound on delete batches, sized from the retention window (plus the live window) with a
   * 10x margin so a table at the retention cap is emptied in one call. Reused for the retention
   * prune, where overshoot is harmless because the next backfill prunes again.
   */
  private static final int MAX_DELETE_BATCHES =
      (int)
          ((NUM_BACKFILLED_COMMITS_RETAINED + MAX_NUM_COMMITS_PER_TABLE)
              * 10
              / NUM_COMMITS_PER_BATCH);

  /** Chunk size for the streamed commit-file content comparison in {@link #hasSameFileContent}. */
  private static final int CONTENT_COMPARE_BUFFER_BYTES = 8192;

  /**
   * {@link BaseException} codes from FileIO that retrying cannot fix (for example, an S3 bucket
   * whose region cannot be resolved, or a local path through a symbolic link); see {@link
   * #findMissingPublishedCommitFile}.
   */
  private static final Set<ErrorCode> PERMANENT_FILE_IO_ERRORS =
      EnumSet.of(
          ErrorCode.FAILED_PRECONDITION, ErrorCode.PERMISSION_DENIED, ErrorCode.INVALID_ARGUMENT);

  private final SessionFactory sessionFactory;
  private final ServerProperties serverProperties;
  private final FileOperations fileOperations;

  public DeltaCommitRepository(
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      FileOperations fileOperations) {
    this.sessionFactory = sessionFactory;
    this.serverProperties = serverProperties;
    this.fileOperations = fileOperations;
  }

  /**
   * Result of querying unbackfilled commits for a table.
   *
   * @param commits unbackfilled commits (descending version order, newest first)
   * @param latestTableVersion the latest commit version (0 if no commits)
   * @param oldestVersion the oldest unbackfilled version (used for pagination base); the latest
   *     version when nothing is unbackfilled
   */
  record CommitQueryResult(
      List<DeltaCommitDAO> commits, long latestTableVersion, long oldestVersion) {}

  /**
   * Query unbackfilled commits for a table within an existing session. Returns commits in
   * descending version order (newest first) and the latest table version.
   *
   * <p>Handles empty tables (returns version 0) and fully backfilled tables (returns empty list
   * with correct version).
   */
  CommitQueryResult getUnbackfilledCommits(Session session, UUID tableId) {
    List<DeltaCommitDAO> allDesc = getNewestCommits(session, tableId);
    if (allDesc.isEmpty()) {
      return new CommitQueryResult(List.of(), 0L, 0L);
    }

    long latestVersion = allDesc.get(0).getCommitVersion();
    List<DeltaCommitDAO> unbackfilled = allDesc.stream().filter(c -> !c.isBackfilled()).toList();
    if (unbackfilled.size() == NUM_NEWEST_COMMITS) {
      // A full page with nothing flagged: the table already outgrew the commit limit, so older
      // unbackfilled rows may lie below the page. Read every row above the backfilled version.
      unbackfilled =
          session
              .createQuery(
                  "FROM DeltaCommitDAO WHERE tableId = :tableId"
                      + " AND commitVersion > :backfilledVersion ORDER BY commitVersion DESC",
                  DeltaCommitDAO.class)
              .setParameter("tableId", tableId)
              .setParameter("backfilledVersion", backfilledVersionOf(session, tableId, allDesc))
              .list();
    }

    if (unbackfilled.size() > MAX_NUM_COMMITS_PER_TABLE) {
      LOGGER.error(
          "Table {} has {} unbackfilled commits, exceeds limit {}.",
          tableId,
          unbackfilled.size(),
          MAX_NUM_COMMITS_PER_TABLE);
    }

    long oldestVersion =
        unbackfilled.isEmpty()
            ? latestVersion
            : unbackfilled.get(unbackfilled.size() - 1).getCommitVersion();
    return new CommitQueryResult(unbackfilled, latestVersion, oldestVersion);
  }

  /**
   * The table's backfilled version: the highest flagged row, or one below the oldest row when
   * nothing is flagged (versions below the oldest row either predate onboarding or were backfilled
   * and deleted by an earlier server). A page from {@link #getNewestCommits} normally holds the
   * highest flagged row, because the unflagged rows above it are capped at {@link
   * #MAX_NUM_COMMITS_PER_TABLE}, below the page size. A full page with nothing flagged means the
   * table already outgrew that cap, so the answer is read from the whole log instead.
   *
   * @param allDesc a non-empty page of the table's commit rows, newest first
   */
  private static long backfilledVersionOf(
      Session session, UUID tableId, List<DeltaCommitDAO> allDesc) {
    Optional<Long> highestFlagged =
        allDesc.stream()
            .filter(DeltaCommitDAO::isBackfilled)
            .findFirst()
            .map(DeltaCommitDAO::getCommitVersion);
    if (highestFlagged.isPresent()) {
      return highestFlagged.get();
    }
    if (allDesc.size() < NUM_NEWEST_COMMITS) {
      return allDesc.get(allDesc.size() - 1).getCommitVersion() - 1L;
    }
    Long flagged =
        session
            .createQuery(
                "SELECT MAX(commitVersion) FROM DeltaCommitDAO"
                    + " WHERE tableId = :tableId AND isBackfilled = true",
                Long.class)
            .setParameter("tableId", tableId)
            .uniqueResult();
    if (flagged != null) {
      return flagged;
    }
    return session
            .createQuery(
                "SELECT MIN(commitVersion) FROM DeltaCommitDAO WHERE tableId = :tableId",
                Long.class)
            .setParameter("tableId", tableId)
            .uniqueResult()
        - 1L;
  }

  /**
   * Retrieves commits for a managed Delta table within a specified version range.
   *
   * <p>This method returns commits that fall within the requested version range [startVersion,
   * endVersion]. The response includes both the list of commits and the latest table version.
   *
   * <p><b>Pagination:</b> Results may be further reduced to MAX_NUM_COMMITS_PER_TABLE commits per
   * request if they exceed. Earlier (lower version) commits in the version range of [startVersion,
   * endVersion] will be kept and later (higher version) commits in the version range will be
   * trimmed in order to keep the result within the limit.
   *
   * <p><b>Backfilled commits:</b> Commits flagged as backfilled are omitted. If everything is
   * backfilled, this method returns an empty commit list but still returns the correct
   * latestTableVersion.
   *
   * <p><b>Empty table behavior:</b> If the table has no commits yet, returns latestTableVersion=0
   * with an empty commit list.
   *
   * <p>The returned commits are ordered by version in descending order (newest first).
   */
  public DeltaGetCommitsResponse getCommits(DeltaGetCommits rpc) {
    serverProperties.checkManagedTableEnabled();

    ValidationUtils.checkArgument(rpc.getTableId() != null, "Field can not be null: table_id");
    ValidationUtils.checkArgument(
        rpc.getStartVersion() != null, "Field can not be null: start_version");
    UUID tableId = UUID.fromString(rpc.getTableId());
    long startVersion = rpc.getStartVersion();
    Optional<Long> endVersion = Optional.ofNullable(rpc.getEndVersion());
    ValidationUtils.checkArgument(startVersion >= 0, "Field must be >=0: start_version");
    ValidationUtils.checkArgument(
        endVersion.filter(x -> x < startVersion).isEmpty(),
        "end_version must be >=start_version if set");

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          // Validate table exists and is managed Delta
          TableInfoDAO tableInfoDAO = session.get(TableInfoDAO.class, tableId);
          if (tableInfoDAO == null) {
            throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + tableId);
          }
          validateTable(tableInfoDAO);

          CommitQueryResult result = getUnbackfilledCommits(session, tableId);

          // Apply version range filter + pagination
          long paginatedEnd =
              Math.max(startVersion, result.oldestVersion()) + MAX_NUM_COMMITS_PER_TABLE - 1;
          long effectiveEnd = Math.min(endVersion.orElse(Long.MAX_VALUE), paginatedEnd);

          List<DeltaCommitInfo> commits =
              result.commits().stream()
                  .filter(
                      c ->
                          c.getCommitVersion() >= startVersion
                              && c.getCommitVersion() <= effectiveEnd)
                  .map(DeltaCommitDAO::toCommitInfo)
                  .collect(Collectors.toList());
          return new DeltaGetCommitsResponse()
              .commits(commits)
              .latestTableVersion(result.latestTableVersion());
        },
        "Failed to get commits",
        /* readOnly= */ true,
        Optional.of(TRANSACTION_REPEATABLE_READ));
  }

  /**
   * Commits a new version to a managed Delta table with coordinated commit semantics.
   *
   * <p>This method handles three types of commit operations:
   *
   * <ul>
   *   <li><b>Onboarding commit:</b> The first commit sent to Unity Catalog for this table
   *   <li><b>Normal commit:</b> A new version commit with optional backfill notification
   *   <li><b>Backfill-only commit:</b> No new version, only reports backfilled versions
   * </ul>
   *
   * <p>The method validates the commit, ensures the table is a managed Delta table, and performs
   * the appropriate commit operation within a transaction.
   *
   * <p>Replaying a commit already accepted for this table is an idempotent no-op success (not a
   * conflict), so a client that lost the response can safely resend. See {@link
   * #exceptionForAlreadyTakenVersion}.
   *
   * @param commit the commit request containing version info, metadata, and backfill information
   * @throws BaseException if the commit is invalid, table is not found, or commit limits are
   *     exceeded
   */
  public void postCommit(DeltaCommit commit) {
    try {
      withPublishedCommitVerification(
          filesChecked -> {
            postCommitInTransaction(commit, filesChecked);
            return null;
          });
    } catch (CommitAlreadyAcceptedException e) {
      // Idempotent replay: the transaction rolled back to a no-op. Report success.
    } catch (CommitContentCheckRequiredException e) {
      // Version no longer retained, so the DB couldn't decide: settle it out of the (rolled-back)
      // transaction by comparing file content. A match is a no-op success; a difference throws.
      verifyContentReplayOrThrowConflict(fileOperations, e);
    }
  }

  /**
   * Runs {@code attempt}, and when it asks for published commit files to be checked, HEADs them
   * with no table lock held:
   *
   * <ol>
   *   <li>Run {@code attempt}. If it needs no check, return its result.
   *   <li>HEAD the range it asked for. If every file is present, run {@code attempt} with {@code
   *       filesChecked} set so it can flag the range.
   *   <li>Otherwise read the database again by running {@code attempt} unchecked: another request
   *       may have backfilled the range and log cleanup removed the file. If it no longer needs a
   *       check, return its result. Else HEAD only what it still needs, reject a missing file with
   *       {@code INVALID_ARGUMENT}, and run {@code attempt} with {@code filesChecked} set.
   * </ol>
   *
   * <p>So {@code attempt} runs at most three times and a range is HEADed at most twice. New commits
   * only append and a backfill only flags upward, so a HEADed range still covers whatever the final
   * attempt flags.
   */
  <T> T withPublishedCommitVerification(Function<Boolean, T> attempt) {
    BackfillVerificationRequiredException required;
    try {
      return attempt.apply(false);
    } catch (BackfillVerificationRequiredException e) {
      required = e;
    }
    if (findMissingPublishedCommitFile(
            fileOperations, required.tableLocation, required.fromVersion, required.toVersion)
        .isPresent()) {
      try {
        return attempt.apply(false);
      } catch (BackfillVerificationRequiredException e) {
        requirePublishedCommitFiles(fileOperations, e.tableLocation, e.fromVersion, e.toVersion);
      }
    }
    return attempt.apply(true);
  }

  private void postCommitInTransaction(DeltaCommit commit, boolean filesChecked) {
    serverProperties.checkManagedTableEnabled();
    validateCommit(commit);
    // Extract + shape-validate uniform fields outside the transaction. The subpath check (which
    // needs the table URL) happens later inside validateTableForCommit; everything else
    // uniform-related is settled here.
    Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields =
        DeltaUniformUtils.getUniformFields(commit);
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID tableId = UUID.fromString(commit.getTableId());
          TableInfoDAO tableInfoDAO = session.get(TableInfoDAO.class, tableId);
          if (tableInfoDAO == null) {
            throw new BaseException(
                ErrorCode.TABLE_NOT_FOUND, "Table not found: " + commit.getTableId());
          }
          // Serialize all commit/backfill mutations on this table by write-locking its uc_tables
          // row, matching the Delta update path. This makes the commit-log reads and writes below
          // atomic against a concurrent commit or backfill.
          RepositoryUtils.lockTableForCommit(
              session, tableInfoDAO, tableId, Optional.empty(), ErrorCode.COMMIT_STATE_UNKNOWN);
          validateTableForCommit(session, commit, tableInfoDAO, uniformFields);
          postCommitCore(
              session,
              tableId,
              tableInfoDAO,
              commit,
              uniformFields,
              getNewestCommits(session, tableId),
              filesChecked);
          return null;
        },
        "Error committing to table: " + commit.getTableId(),
        /* readOnly= */ false,
        // The commit log reads after the lock must see a commit that held it. On MySQL's default
        // REPEATABLE READ they would read the snapshot taken before the lock, so a retry of an
        // accepted commit would miss it.
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  /**
   * Shared core of {@link #postCommit} and {@link #applyCommitAndBackfillInSession}: given the
   * newest commits, route to {@link #handleOnboardingCommit} (no prior commits + commit info
   * present), {@link #handleBackfillOnlyCommit} (prior commits + commit info absent), or {@link
   * #handleNormalCommit} (prior commits + commit info present). A backfill-only request against an
   * empty commit log is rejected here directly with a caller-aware message.
   *
   * <p>An idempotent replay is detected within {@link #handleNormalCommit}, which throws {@link
   * CommitAlreadyAcceptedException}.
   */
  private void postCommitCore(
      Session session,
      UUID tableId,
      TableInfoDAO tableInfoDAO,
      DeltaCommit commit,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields,
      List<DeltaCommitDAO> newestCommits,
      boolean filesChecked) {
    if (newestCommits.isEmpty()) {
      if (commit.getCommitInfo() == null) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT,
            "Backfill request requires a prior commit; the table's commit log is empty.");
      }
      handleOnboardingCommit(session, tableId, tableInfoDAO, commit, uniformFields);
    } else {
      long backfilledThrough = backfilledVersionOf(session, tableId, newestCommits);
      DeltaCommitDAO lastCommitDAO = newestCommits.get(0);
      if (commit.getCommitInfo() == null) {
        // latestBackfilledVersion non-null guaranteed upstream (UC REST: validateCommit;
        // Delta update: DeltaUpdateTableMapper checkNotNull).
        assert (commit.getLatestBackfilledVersion() != null);
        handleBackfillOnlyCommit(
            session,
            tableInfoDAO,
            commit.getLatestBackfilledVersion(),
            backfilledThrough,
            lastCommitDAO.getCommitVersion(),
            filesChecked);
      } else {
        handleNormalCommit(
            session,
            tableId,
            tableInfoDAO,
            commit,
            uniformFields,
            backfilledThrough,
            lastCommitDAO,
            filesChecked);
      }
    }
  }

  /**
   * Handles an onboarding commit, which is the very first commit sent to Unity Catalog for a table.
   *
   * <p>An onboarding commit must include commit information (version, timestamp, file details) but
   * does not perform backfilling since there are no prior Unity Catalog-managed versions. A managed
   * Delta table carries the {@code catalogManaged} feature, so engines commit through the catalog
   * from version 0 on, and its first catalog commit must be version 1. After this commit, Unity
   * Catalog is the commit coordinator for the table.
   *
   * <p>The method saves the commit and optionally updates table metadata if provided.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table being committed to
   * @param tableInfoDAO the table information data access object
   * @param commit the commit request containing version info and optional metadata
   * @throws BaseException if the commit info is null, the commit's {@code metadata.schema} has no
   *     columns, or the commit is not version 1
   */
  private static void handleOnboardingCommit(
      Session session,
      UUID tableId,
      TableInfoDAO tableInfoDAO,
      DeltaCommit commit,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields) {
    DeltaCommitInfo commitInfo = commit.getCommitInfo();
    ValidationUtils.checkArgument(
        commitInfo != null,
        "Field can not be null: %s in onboarding commit",
        DeltaCommit.JSON_PROPERTY_COMMIT_INFO);
    validateMetadataSchemaForNewCommit(commit.getMetadata());
    if (commitInfo.getVersion() != 1L) {
      throw notNextVersionException(/* lastCommitVersion= */ 0L, commitInfo.getVersion());
    }
    saveCommit(session, tableId, commitInfo);
    updateTableFromCommit(session, tableId, tableInfoDAO, commit, uniformFields);
  }

  /**
   * Handles a commit request that only performs backfilling without adding a new commit version.
   *
   * <p>This method is called when a commit request has no commit info but specifies a backfilled
   * version. It validates that the backfilled version is not greater than the last committed
   * version, then delegates to the backfill logic to flag the newly backfilled commits.
   *
   * @param session the Hibernate session for database operations
   * @param tableInfoDAO the table information data access object
   * @param latestBackfilledVersion the version up to which backfilling has already been performed
   * @param backfilledThrough the table's current backfilled version
   * @param lastCommitVersion the version number of the last commit currently in the database
   * @param filesChecked true on the retry, after the published files for this request were HEADed
   * @throws BaseException if the backfilled version is greater than the last commit version
   * @throws BackfillVerificationRequiredException if the published files still need a HEAD
   */
  private static void handleBackfillOnlyCommit(
      Session session,
      TableInfoDAO tableInfoDAO,
      long latestBackfilledVersion,
      long backfilledThrough,
      long lastCommitVersion,
      boolean filesChecked) {
    if (latestBackfilledVersion > lastCommitVersion) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "Should not backfill version %d while the last version committed is %d",
              latestBackfilledVersion, lastCommitVersion));
    }
    ensurePublishedRangeVerified(
        tableInfoDAO, backfilledThrough, latestBackfilledVersion, filesChecked);
    backfillCommits(session, tableInfoDAO.getId(), latestBackfilledVersion, backfilledThrough);
  }

  /**
   * Apply commit-log changes (add-commit and/or set-latest-backfilled-version) for the Delta
   * update-table endpoint, going through the shared {@link #postCommitCore} so the commit-log
   * progression is identical to {@link #postCommit}. Differs from {@code postCommit} on three
   * points:
   *
   * <ul>
   *   <li>does not open its own transaction -- the caller ({@link
   *       io.unitycatalog.server.persist.TableRepository}) holds it;
   *   <li>does not validate table-URI equality -- the Delta endpoint resolves the table by name and
   *       id;
   *   <li>does not project commit metadata onto the DAO -- the Delta path sends metadata changes as
   *       sibling {@code TableUpdate} actions which the mapper has already applied.
   * </ul>
   *
   * <p>The metadata-location subpath check on {@code uniformFields} runs here (the table location
   * comes from the DAO). Property/block-presence consistency is the responsibility of {@link
   * io.unitycatalog.server.service.delta.DeltaUpdateTableMapper#applyUpdates}, which runs against
   * the post-update {@link MutablePropertyMap} view; this method only sees the DAO.
   *
   * <p>Package-private because the only caller today is {@link
   * io.unitycatalog.server.persist.TableRepository}; widen the visibility once a second caller
   * needs it.
   *
   * @param session active Hibernate session owned by the caller's transaction.
   * @param dao the table to commit.
   * @param deltaCommitOpt the {@code add-commit} payload, if any; converted internally to the UC
   *     {@link DeltaCommitInfo} shape before dispatch.
   * @param uniformFields extracted + shape-validated UniForm-Iceberg fields from the same {@code
   *     add-commit}, if any; must be empty when {@code deltaCommitOpt} is empty.
   * @param latestBackfilledVersion the {@code set-latest-backfilled-version} target, if any. Same
   *     value as the Delta wire field {@code latest-published-version}. When paired with {@code
   *     deltaCommitOpt}, the helper runs both in one read of the commit log.
   * @param newestCommits the commit log head that {@link #readNewestCommitsOrThrowIfTaken} read
   *     earlier in this transaction for the same commit, which also ran the managed-table and
   *     commit-info checks; when empty, those checks run and the commit log is read here.
   * @param filesChecked true on the retry, after the published files for this request were HEADed
   */
  void applyCommitAndBackfillInSession(
      Session session,
      TableInfoDAO dao,
      Optional<DeltaCommitInfo> commitInfoOpt,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields,
      Optional<Long> latestBackfilledVersion,
      Optional<List<DeltaCommitDAO>> newestCommits,
      boolean filesChecked) {
    ValidationUtils.checkArgument(
        commitInfoOpt.isPresent() || latestBackfilledVersion.isPresent(),
        "At least one of add-commit or set-latest-backfilled-version is required.");
    if (uniformFields.isPresent() && commitInfoOpt.isEmpty()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, UNIFORM_WITHOUT_COMMIT_MESSAGE);
    }
    if (newestCommits.isEmpty()) {
      serverProperties.checkManagedTableEnabled();
    }
    uniformFields.ifPresent(
        uf ->
            DeltaUniformUtils.requireMetadataLocationSubpath(
                uf.metadataLocation(),
                NormalizedURL.from(dao.getUrl()),
                DeltaUniformUtils.FieldNames.DELTA_REST));
    if (newestCommits.isEmpty()) {
      // Same per-field commit-info check as the UC REST validateCommit path.
      commitInfoOpt.ifPresent(DeltaCommitRepository::validateCommitInfo);
    }
    postCommitCore(
        session,
        dao.getId(),
        dao,
        new DeltaCommit()
            .commitInfo(commitInfoOpt.orElse(null))
            .latestBackfilledVersion(latestBackfilledVersion.orElse(null)),
        uniformFields,
        newestCommits.orElseGet(() -> getNewestCommits(session, dao.getId())),
        filesChecked);
  }

  /**
   * Handles a normal commit operation that adds a new version to the table.
   *
   * <p>A normal commit is any commit after the initial onboarding commit. It must include commit
   * info and may optionally:
   *
   * <ul>
   *   <li>Report backfilled versions to trigger cleanup of old commits
   *   <li>Update table metadata (schema, properties, description)
   * </ul>
   *
   * <p>The method validates that:
   *
   * <ul>
   *   <li>The new version is greater than the current version
   *   <li>If metadata includes a schema, it has at least one column
   *   <li>The new version is exactly the next version (no gaps)
   *   <li>The backfilled version (if provided) is valid
   *   <li>Adding the new commit won't exceed the maximum commits per table limit
   * </ul>
   *
   * <p>A commit at an already-taken version is resolved by {@link
   * #exceptionForAlreadyTakenVersion}: a recognized replay throws {@link
   * CommitAlreadyAcceptedException}; a version no longer retained, which needs an
   * out-of-transaction content check, throws {@link CommitContentCheckRequiredException}; anything
   * else is a genuine conflict.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table
   * @param tableInfoDAO the table information data access object
   * @param commit the commit request containing version info, optional backfill, and metadata
   * @param backfilledThrough the table's current backfilled version
   * @param lastCommitDAO the last commit already in the database
   * @param filesChecked true on the retry, after the published files for this request were HEADed
   * @throws CommitAlreadyAcceptedException if this is an idempotent replay of an accepted commit
   * @throws CommitContentCheckRequiredException if an unretained version needs a content check
   * @throws BackfillVerificationRequiredException if the published files still need a HEAD
   * @throws BaseException if the commit version is invalid, already exists, or violates constraints
   */
  private static void handleNormalCommit(
      Session session,
      UUID tableId,
      TableInfoDAO tableInfoDAO,
      DeltaCommit commit,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields,
      long backfilledThrough,
      DeltaCommitDAO lastCommitDAO,
      boolean filesChecked) {
    DeltaCommitInfo commitInfo = Objects.requireNonNull(commit.getCommitInfo());
    long lastCommitVersion = lastCommitDAO.getCommitVersion();
    long newCommitVersion = commitInfo.getVersion();
    if (newCommitVersion <= lastCommitVersion) {
      // This version is already taken: throw the outcome (replay, content-check, or conflict).
      throw exceptionForAlreadyTakenVersion(
          session,
          tableInfoDAO,
          newCommitVersion,
          commitInfo.getFileName(),
          backfilledThrough,
          lastCommitDAO);
    }
    validateMetadataSchemaForNewCommit(commit.getMetadata());
    if (newCommitVersion > lastCommitVersion + 1) {
      throw notNextVersionException(lastCommitVersion, newCommitVersion);
    }
    // getLatestBackfilledVersion may or may not be null because normal commit may or may
    // not notify a backfill in the same request
    Optional<Long> latestBackfilledVersion =
        Optional.ofNullable(commit.getLatestBackfilledVersion());
    if (latestBackfilledVersion.filter(x -> x > lastCommitVersion).isPresent()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "Latest backfilled version %d cannot be greater than the last commit version = %d",
              latestBackfilledVersion.get(), lastCommitVersion));
    }
    checkCommitLimit(tableId, newCommitVersion, latestBackfilledVersion, backfilledThrough);
    // HEAD before any persist, so a missing or unreadable file rolls nothing back and does not
    // hold the table lock. The retry of this method performs the save and the backfill.
    latestBackfilledVersion.ifPresent(
        latestBackfilled ->
            ensurePublishedRangeVerified(
                tableInfoDAO, backfilledThrough, latestBackfilled, filesChecked));
    saveCommit(session, tableId, commitInfo);
    updateTableFromCommit(session, tableId, tableInfoDAO, commit, uniformFields);
    latestBackfilledVersion.ifPresent(
        latestBackfilled -> backfillCommits(session, tableId, latestBackfilled, backfilledThrough));
  }

  private static BaseException notNextVersionException(
      long lastCommitVersion, long newCommitVersion) {
    return new BaseException(
        ErrorCode.INVALID_ARGUMENT,
        String.format(
            "Commit version must be the next version after the latest commit %d, but got %d",
            lastCommitVersion, newCommitVersion));
  }

  /**
   * Validates that adding the new commit will not exceed the maximum number of commits allowed per
   * table after the commit (and backfill if any) is finished.
   *
   * @param tableId the unique identifier of the table
   * @param newCommitVersion the version number of the new commit being added
   * @param latestBackfilledVersion optional backfilled version specified in the commit request
   * @param backfilledThrough the table's current backfilled version
   * @throws BaseException if the commit would exceed the maximum commits per table limit
   */
  private static void checkCommitLimit(
      UUID tableId,
      long newCommitVersion,
      Optional<Long> latestBackfilledVersion,
      long backfilledThrough) {
    // A request may only move the backfilled version forward, so the window after this request is
    // everything above whichever of the two is higher.
    long effectiveBackfilledVersion =
        Math.max(backfilledThrough, latestBackfilledVersion.orElse(backfilledThrough));
    if (newCommitVersion - effectiveBackfilledVersion > MAX_NUM_COMMITS_PER_TABLE) {
      throw new BaseException(
          ErrorCode.RESOURCE_EXHAUSTED, "Max number of commits per table reached: " + tableId);
    }
  }

  /**
   * Prunes rows that have aged out of retention, then flags versions {@code (backfilledThrough,
   * latestBackfilledVersion]} as backfilled, which moves them out of the live commit window.
   * Flagged rows stay put until a later backfill prunes them.
   *
   * <p>The published-file check happens before this method, outside the transaction. Callers must
   * invoke {@link #ensurePublishedRangeVerified} first so a missing file never gets flagged.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table
   * @param latestBackfilledVersion the version up to which backfilling should be performed
   * @param backfilledThrough the table's current backfilled version
   */
  private static void backfillCommits(
      Session session, UUID tableId, long latestBackfilledVersion, long backfilledThrough) {
    if (latestBackfilledVersion <= backfilledThrough) {
      // Re-reporting a version that is already backfilled is fine, but a no-op.
      return;
    }
    // Prune first: the native DELETE bypasses the session, so a row it removes must not be loaded
    // and flagged below, or the flush would update a row that no longer exists. The rows already in
    // the session are the newest page, which is always above the prune bound.
    pruneRetainedCommits(session, tableId, latestBackfilledVersion);
    // Flag through the entities rather than a bulk UPDATE: the rows were already loaded into this
    // session, and a bulk UPDATE would leave those instances stale for the rest of the transaction
    // (the Delta update path builds its response from them).
    session
        .createQuery(
            "FROM DeltaCommitDAO WHERE tableId = :tableId"
                + " AND commitVersion > :fromVersion AND commitVersion <= :toVersion",
            DeltaCommitDAO.class)
        .setParameter("tableId", tableId)
        .setParameter("fromVersion", backfilledThrough)
        .setParameter("toVersion", latestBackfilledVersion)
        .list()
        .forEach(c -> c.setBackfilled(true));
  }

  /**
   * Throws {@link BackfillVerificationRequiredException} when versions {@code (backfilledThrough,
   * latestBackfilledVersion]} still need their published files HEADed. No-op when {@code
   * filesChecked} is set, or when the request backfills nothing new.
   *
   * <p>Called before any commit row is written, while the table lock is held. The thrown exception
   * rolls that transaction back so {@link #withPublishedCommitVerification} can HEAD the range with
   * no lock and no open transaction.
   */
  private static void ensurePublishedRangeVerified(
      TableInfoDAO tableInfoDAO,
      long backfilledThrough,
      long latestBackfilledVersion,
      boolean filesChecked) {
    if (filesChecked || latestBackfilledVersion <= backfilledThrough) {
      return;
    }
    throw new BackfillVerificationRequiredException(
        NormalizedURL.from(tableInfoDAO.getUrl()), backfilledThrough + 1L, latestBackfilledVersion);
  }

  /** Absolute path of the table's {@code _delta_log} directory. */
  static String deltaLogDir(NormalizedURL tableLocation) {
    return tableLocation + "/_delta_log";
  }

  /**
   * Absolute path of the published Delta commit file for {@code version} under {@code
   * tableLocation}. Locale.ROOT keeps the zero-padded name ASCII-digit regardless of server locale.
   */
  static String publishedCommitPath(NormalizedURL tableLocation, long version) {
    return String.format(Locale.ROOT, "%s/%020d.json", deltaLogDir(tableLocation), version);
  }

  /**
   * Absolute path of the staged commit file {@code fileName} under {@code
   * tableLocation/_delta_log/_staged_commits}.
   */
  static String stagedCommitPath(NormalizedURL tableLocation, String fileName) {
    return String.format(
        Locale.ROOT, "%s/_staged_commits/%s", deltaLogDir(tableLocation), fileName);
  }

  /**
   * HEADs each published {@code _delta_log/<version>.json} in [{@code fromVersion}, {@code
   * toVersion}]. No-op when {@code fromVersion > toVersion}.
   *
   * <p>Called outside the commit transaction, after {@link BackfillVerificationRequiredException}
   * has released the table lock. A definitively absent file means the client reported a backfill
   * that did not complete: {@code INVALID_ARGUMENT} (400), since retrying cannot help until the
   * file is published. Storage failures follow {@link #findMissingPublishedCommitFile}.
   */
  static void requirePublishedCommitFiles(
      FileOperations fileOperations,
      NormalizedURL tableLocation,
      long fromVersion,
      long toVersion) {
    Optional<String> missingPath =
        findMissingPublishedCommitFile(fileOperations, tableLocation, fromVersion, toVersion);
    if (missingPath.isPresent()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Cannot backfill through version "
              + toVersion
              + ": published commit file is missing: "
              + missingPath.get());
    }
  }

  /**
   * The first published {@code _delta_log/<version>.json} in [{@code fromVersion}, {@code
   * toVersion}] that does not exist, if any.
   *
   * <p>A {@link BaseException} with a permanent code ({@code FAILED_PRECONDITION}, {@code
   * PERMISSION_DENIED}, {@code INVALID_ARGUMENT}) from FileIO, whether from acquisition (e.g. an
   * unresolvable S3 bucket region) or from a HEAD (e.g. a local path through a symbolic link),
   * passes through unchanged: retrying cannot help, and nothing has been persisted. Any other
   * acquisition, HEAD, or close failure leaves existence undetermined and becomes {@code
   * COMMIT_STATE_UNKNOWN} (500, retriable), matching {@link #verifyContentReplayOrThrowConflict}.
   */
  private static Optional<String> findMissingPublishedCommitFile(
      FileOperations fileOperations,
      NormalizedURL tableLocation,
      long fromVersion,
      long toVersion) {
    if (fromVersion > toVersion) {
      return Optional.empty();
    }
    // Record a miss inside the FileIO block and return it after, so it is never confused with a
    // storage failure caught below. v == toVersion is an explicit stop so v++ cannot overflow at
    // MAX_VALUE.
    String missingPath = null;
    try (FileIO fileIO = fileOperations.getFileIO(tableLocation)) {
      for (long v = fromVersion; ; v++) {
        String path = publishedCommitPath(tableLocation, v);
        if (!publishedFileExists(fileIO, path)) {
          missingPath = path;
          break;
        }
        if (v == toVersion) {
          break;
        }
      }
    } catch (Exception e) {
      if (e instanceof BaseException be && PERMANENT_FILE_IO_ERRORS.contains(be.getErrorCode())) {
        throw be;
      }
      throw new BaseException(
          ErrorCode.COMMIT_STATE_UNKNOWN,
          "Could not verify the published commit files under "
              + deltaLogDir(tableLocation)
              + " for backfill through version "
              + toVersion
              + "; retry the request.",
          e);
    }
    return Optional.ofNullable(missingPath);
  }

  /**
   * Whether the published commit file at {@code path} exists.
   *
   * <p>S3 answers a HEAD on a missing key with 403 rather than 404 unless the caller may list the
   * bucket, and the read credentials vended for a table may list only under the table's prefix (a
   * HEAD carries no {@code s3:prefix}). So a 403 from an S3 HEAD is settled by listing the key
   * itself, which those credentials may do. A listing failure leaves existence undetermined.
   */
  private static boolean publishedFileExists(FileIO fileIO, String path) {
    try {
      return fileIO.newInputFile(path).exists();
    } catch (S3Exception headFailure) {
      if (headFailure.statusCode() != 403
          || !(fileIO instanceof SupportsPrefixOperations prefixOps)) {
        throw headFailure;
      }
      try {
        for (FileInfo file : prefixOps.listPrefix(path)) {
          if (file.location().equals(path)) {
            return true;
          }
        }
        return false;
      } catch (RuntimeException listFailure) {
        headFailure.addSuppressed(listFailure);
        throw headFailure;
      }
    }
  }

  /**
   * Persists a new commit record to the database.
   *
   * <p>Converts the commit info into a data access object and saves it to the commit repository.
   * This record includes the version number, timestamp, and file metadata for the commit.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table
   * @param commitInfo the commit information containing version, timestamp, and file details
   */
  private static void saveCommit(Session session, UUID tableId, DeltaCommitInfo commitInfo) {
    DeltaCommitDAO deltaCommitDAO = DeltaCommitDAO.from(tableId, commitInfo);
    session.persist(deltaCommitDAO);
  }

  /**
   * Returns the exception the caller must throw for an {@code add-commit} whose {@code version} is
   * already taken. Returning (rather than throwing) keeps the {@code throw} at the call site, so
   * this stays a total function that always yields an outcome. A client that lost the response to
   * an accepted commit may safely resend; recognizing the replay lets the server report success
   * (via a rolled-back no-op) instead of a spurious conflict.
   *
   * <p>The client-generated per-commit-unique UUID in the file name is the dedup handle: same name
   * -&gt; replay, different name -&gt; conflict. This works for backfilled versions too, as long as
   * their row is still retained, which is the case that would otherwise stall a retrying writer.
   * Only a version with no row at all -- aged out of retention, or backfilled before rows were
   * retained -- defers to an out-of-transaction file-content check.
   *
   * <p>The caller must hold the table lock (see {@link RepositoryUtils#lockTableForCommit}).
   *
   * @return a {@link CommitAlreadyAcceptedException} on a recognized replay; a {@link
   *     CommitContentCheckRequiredException} when an unretained version needs a content check; or a
   *     {@link BaseException} ({@code COMMIT_VERSION_CONFLICT} for a genuine conflict, {@code
   *     INTERNAL} if the live commit window is inconsistent)
   */
  private static RuntimeException exceptionForAlreadyTakenVersion(
      Session session,
      TableInfoDAO tableInfoDAO,
      long version,
      String fileName,
      long backfilledThrough,
      DeltaCommitDAO lastCommitDAO) {
    UUID tableId = tableInfoDAO.getId();
    // The last commit is already in hand and is the version a writer most often retries; anything
    // else costs one indexed lookup.
    DeltaCommitDAO existing =
        version == lastCommitDAO.getCommitVersion()
            ? lastCommitDAO
            : findCommitByVersion(session, tableId, version).orElse(null);
    if (existing == null) {
      if (version > backfilledThrough) {
        // Versions in the live window are contiguous, and the caller holds the table write lock, so
        // no concurrent backfill can have removed this one. A gap means uc_delta_commits is
        // internally inconsistent.
        return new BaseException(
            ErrorCode.INTERNAL,
            "Inconsistent uc_delta_commits table for table "
                + tableId
                + ": no row tracked at in-range commit version "
                + version);
      }
      // Backfilled and no longer retained, so the file name is gone and the DB alone can't tell a
      // replay from a conflict. Defer to a content check.
      return new CommitContentCheckRequiredException(
          NormalizedURL.from(tableInfoDAO.getUrl()), version, fileName);
    }
    if (existing.getCommitFilename().equals(fileName)) {
      return new CommitAlreadyAcceptedException();
    }
    return new BaseException(
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted. Version "
            + version
            + " was accepted with commit file "
            + existing.getCommitFilename()
            + ", but the request carried "
            + fileName
            + ".");
  }

  /**
   * Looks up the commit tracked at a specific version of a table, or empty if none. At most one row
   * can match, per the {@code (table_id, commit_version)} unique constraint on {@link
   * DeltaCommitDAO}.
   */
  private static Optional<DeltaCommitDAO> findCommitByVersion(
      Session session, UUID tableId, long commitVersion) {
    Query<DeltaCommitDAO> query =
        session.createQuery(
            "FROM DeltaCommitDAO WHERE tableId = :tableId AND commitVersion = :commitVersion",
            DeltaCommitDAO.class);
    query.setParameter("tableId", tableId);
    query.setParameter("commitVersion", commitVersion);
    return query.uniqueResultOptional();
  }

  /**
   * Settles a {@link CommitContentCheckRequiredException} out of the transaction by comparing the
   * incoming staged commit file against the published {@code _delta_log/<version>.json} (both are
   * immutable once written, so this is safe to read outside the table lock):
   *
   * <ul>
   *   <li>identical content -&gt; a replay of the already-published commit; returns normally so the
   *       caller reports an idempotent no-op success.
   *   <li>a definitive difference -&gt; another writer won this version; throws {@code
   *       COMMIT_VERSION_CONFLICT} (409).
   *   <li>either file unreadable -&gt; {@code COMMIT_STATE_UNKNOWN} (500, retriable), so the client
   *       retries rather than receiving a false conflict.
   * </ul>
   */
  static void verifyContentReplayOrThrowConflict(
      FileOperations fileOperations, CommitContentCheckRequiredException check) {
    String publishedPath = publishedCommitPath(check.tableLocation, check.version);
    String stagedPath = stagedCommitPath(check.tableLocation, check.stagedFileName);
    boolean sameContent;
    // getFileIO can vend credentials (cloud paths) and open resources, so it is acquired inside the
    // guarded block (and closed): a vend or read failure is equally "cannot determine" and must
    // fail open to COMMIT_STATE_UNKNOWN.
    try (FileIO fileIO = fileOperations.getFileIO(check.tableLocation)) {
      sameContent =
          hasSameFileContent(fileIO.newInputFile(publishedPath), fileIO.newInputFile(stagedPath));
    } catch (Exception e) {
      throw new BaseException(
          ErrorCode.COMMIT_STATE_UNKNOWN,
          "Could not determine whether commit version "
              + check.version
              + " is a replay: unable to read the staged or published commit file for the table at "
              + check.tableLocation
              + "; retry the request.",
          e);
    }
    if (!sameContent) {
      throw new BaseException(
          ErrorCode.COMMIT_VERSION_CONFLICT,
          "Commit version already accepted. Version " + check.version + " is already published.");
    }
  }

  /**
   * Whether two files have identical content, streamed in lockstep with a fixed buffer. The staged
   * file is client-influenced, so -- unlike a client-side library -- the server must never read it
   * wholesale into memory. Reading both streams in step bounds memory to one buffer and bounds the
   * read to the smaller file: a client that inflates its staged file only forces a read up to the
   * (real, bounded) published file's length before the size mismatch surfaces as a non-equal.
   *
   * <p>A missing file makes {@code newStream()} throw, which the caller turns into {@code
   * COMMIT_STATE_UNKNOWN} -- deliberately not treated as "not equal", so a missing file never
   * becomes a false conflict.
   */
  private static boolean hasSameFileContent(InputFile a, InputFile b) throws IOException {
    try (InputStream streamA = a.newStream();
        InputStream streamB = b.newStream()) {
      byte[] bufA = new byte[CONTENT_COMPARE_BUFFER_BYTES];
      byte[] bufB = new byte[CONTENT_COMPARE_BUFFER_BYTES];
      while (true) {
        int nA = streamA.readNBytes(bufA, 0, bufA.length);
        int nB = streamB.readNBytes(bufB, 0, bufB.length);
        if (nA == 0 && nB == 0) {
          return true; // both reached EOF with all bytes equal
        }
        if (nA != nB || !Arrays.equals(bufA, 0, nA, bufB, 0, nB)) {
          return false; // differing bytes, or one file is shorter (size mismatch)
        }
      }
    }
  }

  /**
   * Deletes commit rows that have fallen more than {@link #NUM_BACKFILLED_COMMITS_RETAINED}
   * versions behind {@code latestBackfilledVersion}. The version exactly that far behind is kept. A
   * retry at an older version goes back to the staged-vs-published content check, which is the
   * behaviour from before rows were retained.
   *
   * <p>Called on every backfill that flags new rows, so in steady state only a handful of rows have
   * newly aged out. Deletes in batches, up to {@link #MAX_DELETE_BATCHES}; anything left after that
   * is picked up by the next backfill, so this does not need to run to completion.
   *
   * @return the number of rows deleted
   */
  private static int pruneRetainedCommits(
      Session session, UUID tableId, long latestBackfilledVersion) {
    // Nothing can be older than the window yet, so skip the DELETE.
    if (latestBackfilledVersion <= NUM_BACKFILLED_COMMITS_RETAINED) {
      return 0;
    }
    long pruneThrough = latestBackfilledVersion - NUM_BACKFILLED_COMMITS_RETAINED - 1L;
    int total = 0;
    for (int i = 0; i < MAX_DELETE_BATCHES; i++) {
      NativeQuery<?> query =
          session.createNativeQuery(
              buildBatchDeleteQuery("table_id = :tableId AND commit_version <= :pruneThrough"));
      query.setParameter("tableId", tableId);
      query.setParameter("pruneThrough", pruneThrough);
      query.setParameter("numCommitsPerBatch", NUM_COMMITS_PER_BATCH);
      int deleted = query.executeUpdate();
      total += deleted;
      if (deleted < NUM_COMMITS_PER_BATCH) {
        break;
      }
    }
    return total;
  }

  /**
   * Deletes commits for the specified table in a single batch.
   *
   * <p>Unlike {@link #pruneRetainedCommits(Session, UUID, long)}, this method deletes any commits
   * for the table without version filtering. The operation is limited by {@code
   * NUM_COMMITS_PER_BATCH}. Used primarily during table deletion to purge all commit history.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table
   * @return the number of commits actually deleted in this batch
   */
  private static int deleteCommits(Session session, UUID tableId) {
    NativeQuery<?> query = session.createNativeQuery(buildBatchDeleteQuery("table_id = :tableId"));
    query.setParameter("tableId", tableId);
    query.setParameter("numCommitsPerBatch", NUM_COMMITS_PER_BATCH);
    return query.executeUpdate();
  }

  /**
   * Builds a batch DELETE that avoids DELETE...LIMIT, which PostgreSQL does not support: an inner
   * SELECT picks up to :numCommitsPerBatch matching ids and the DELETE removes those ids.
   *
   * <p>The inner SELECT is wrapped in a derived table ({@code batch_to_delete}) purely for MySQL:
   * MySQL rejects both LIMIT directly inside an IN(...) subquery (error 1235) and a subquery that
   * selects from the table being deleted from (error 1093). The wrapper materializes the ids into a
   * temp table first, which sidesteps both. Do not flatten it to a single subquery — the H2 and
   * PostgreSQL tests will still pass, but MySQL will fail at runtime.
   */
  private static String buildBatchDeleteQuery(String whereClause) {
    return "DELETE FROM uc_delta_commits WHERE id IN ("
        + "SELECT id FROM (SELECT id FROM uc_delta_commits "
        + "WHERE "
        + whereClause
        + " "
        + "LIMIT :numCommitsPerBatch) AS batch_to_delete)";
  }

  /**
   * The newest {@link #NUM_NEWEST_COMMITS} commit rows for a table, newest first, or empty if the
   * table has no commits yet (it has not been onboarded to Unity Catalog as commit coordinator).
   *
   * <p>The first row is the table's current version. Unfiltered on purpose: the live window is the
   * top of the log, and the backfilled row just below it is what {@link #backfilledVersionOf}
   * needs.
   */
  private static List<DeltaCommitDAO> getNewestCommits(Session session, UUID tableId) {
    Query<DeltaCommitDAO> query =
        session.createQuery(
            "FROM DeltaCommitDAO WHERE tableId = :tableId ORDER BY commitVersion DESC",
            DeltaCommitDAO.class);
    query.setParameter("tableId", tableId);
    query.setMaxResults(NUM_NEWEST_COMMITS);
    return query.list();
  }

  /**
   * Resolves an {@code add-commit} whose version is already taken, before the request's other
   * updates are applied. A replay must resolve to its original outcome, and checks that depend on
   * the table's current state would wrongly reject it, so the request is settled first. Runs the
   * same checks as {@link #postCommitCore} for a commit with commit info: a recognized replay
   * throws {@link CommitAlreadyAcceptedException}, an unretained version throws {@link
   * CommitContentCheckRequiredException}, and anything else at a taken version is a conflict.
   * Returns normally when the version is free, leaving the commit path to validate it.
   *
   * <p>The caller must hold the table lock (see {@link RepositoryUtils#lockTableForCommit}).
   *
   * @return the newest commits read for the check, so {@link #applyCommitAndBackfillInSession} in
   *     the same transaction can reuse them instead of reading the commit log again.
   */
  List<DeltaCommitDAO> readNewestCommitsOrThrowIfTaken(
      Session session, TableInfoDAO dao, DeltaCommitInfo commitInfo) {
    serverProperties.checkManagedTableEnabled();
    validateCommitInfo(commitInfo);
    List<DeltaCommitDAO> newestCommits = getNewestCommits(session, dao.getId());
    if (newestCommits.isEmpty()) {
      return newestCommits;
    }
    DeltaCommitDAO lastCommitDAO = newestCommits.get(0);
    if (commitInfo.getVersion() <= lastCommitDAO.getCommitVersion()) {
      throw exceptionForAlreadyTakenVersion(
          session,
          dao,
          commitInfo.getVersion(),
          commitInfo.getFileName(),
          backfilledVersionOf(session, dao.getId(), newestCommits),
          lastCommitDAO);
    }
    return newestCommits;
  }

  /**
   * Updates table with metadata and uniform information from a commit, then persists changes. Runs
   * after a replay of an accepted commit has been settled, so the UniForm base converted version is
   * only checked for a new commit.
   *
   * <p>Only a metadata change advances updated_at and updated_by. The Delta API derives the table's
   * etag from updated_at, and a data-only commit must keep it, also on a UniForm table, where every
   * commit carries new Iceberg metadata.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table
   * @param tableInfoDAO the table information data access object to update
   * @param commit the commit request containing optional metadata and uniform information
   */
  private static void updateTableFromCommit(
      Session session,
      UUID tableId,
      TableInfoDAO tableInfoDAO,
      DeltaCommit commit,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields) {
    DeltaUniformUtils.requireBaseConvertedDeltaVersionMatches(tableInfoDAO, uniformFields);
    if (commit.getMetadata() != null) {
      updateTableMetadata(session, tableId, tableInfoDAO, commit.getMetadata());
      tableInfoDAO.setUpdatedBy(IdentityUtils.findPrincipalEmailAddress());
      tableInfoDAO.setUpdatedAt(new Date());
    }
    DeltaUniformUtils.applyToDao(tableInfoDAO, uniformFields);
    if (commit.getMetadata() != null || uniformFields.isPresent()) {
      session.merge(tableInfoDAO);
    }
  }

  /**
   * Updates table metadata including properties, schema (columns), and description based on the
   * metadata provided in a commit. This method handles:
   *
   * <ul>
   *   <li>Properties: Replaces all existing properties with new ones, and clears the UniForm
   *       metadata when the new properties no longer enable UniForm-Iceberg
   *   <li>Schema: Replaces all existing columns with new ones
   *   <li>Description: Updates the table comment
   * </ul>
   *
   * <p>The caller, {@link #updateTableFromCommit}, refreshes the table's updated_at and updated_by.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table
   * @param tableInfoDAO the table information data access object to update
   * @param metadata the metadata containing properties, schema, and/or description updates
   */
  private static void updateTableMetadata(
      Session session, UUID tableId, TableInfoDAO tableInfoDAO, DeltaMetadata metadata) {
    if (metadata.getProperties() != null) {
      // Update properties. They aren't part of TableInfoDAO so they'll do a separate update.
      // A property carried forward unchanged is not checked again, so a table whose properties
      // were stored before the checks existed can still be committed to.
      List<PropertyDAO> stored =
          PropertyRepository.findProperties(session, tableId, Constants.TABLE);
      List<PropertyDAO> replacement =
          PropertyDAO.from(
              metadata.getProperties().getProperties(), stored, tableId, Constants.TABLE);
      stored.forEach(session::remove);
      session.flush();
      replacement.forEach(session::persist);
      DeltaUniformUtils.clearUnlessIcebergEnabled(
          tableInfoDAO, metadata.getProperties().getProperties());
    }

    if (metadata.getSchema() != null) {
      // Checked here, not in validateCommit, so that an already accepted commit can be replayed.
      Optional.ofNullable(metadata.getSchema().getColumns())
          .ifPresent(columns -> ColumnUtils.validateUniqueNames(columns, DataSourceFormat.DELTA));
      // Update columns - clear existing and add new to trigger orphan removal
      List<ColumnInfoDAO> newColumns = ColumnInfoDAO.fromList(metadata.getSchema().getColumns());
      tableInfoDAO.getColumns().clear();
      session.flush(); // Flush to ensure old columns are deleted before adding new ones
      newColumns.forEach(
          c -> {
            c.setId(UUID.randomUUID());
            c.setTable(tableInfoDAO);
          });
      tableInfoDAO.getColumns().addAll(newColumns);
    }

    if (metadata.getDescription() != null) {
      // Update comment
      tableInfoDAO.setComment(metadata.getDescription());
    }
  }

  /**
   * Validates the structure and content of a commit request.
   *
   * <p>This method performs comprehensive validation including:
   *
   * <ul>
   *   <li>Table ID and URI must be non-null and non-empty
   *   <li>If commit info is present: validates version, timestamp, file name, file size, and file
   *       modification timestamp are positive/non-empty
   *   <li>If metadata is present: ensures at least one of description, non-empty properties, or
   *       non-empty schema is set (a schema-only empty {@code metadata.schema} fails here with
   *       {@code INVALID_ARGUMENT})
   *   <li>If metadata properties are present: validates that table ID property matches the commit's
   *       table ID
   *   <li>If a non-empty schema is present: every column passes {@link
   *       ColumnUtils#validateRequiredFields}; an empty {@code metadata.schema} alongside a
   *       description or properties is rejected for new commits after taken-version settlement via
   *       {@link #validateMetadataSchemaForNewCommit}
   *   <li>If commit info is absent: ensures this is a valid backfill-only commit with backfilled
   *       version set and no metadata or uniform
   * </ul>
   *
   * @param commit the commit request to validate
   * @throws BaseException if any validation rule is violated
   */
  private static void validateCommit(DeltaCommit commit) {
    // Validate the commit object
    ValidationUtils.checkArgument(
        commit.getTableId() != null && !commit.getTableId().isEmpty(),
        "Field can not be empty: %s",
        DeltaCommit.JSON_PROPERTY_TABLE_ID);
    ValidationUtils.checkArgument(
        commit.getTableUri() != null && !commit.getTableUri().isEmpty(),
        "Field can not be empty: %s",
        DeltaCommit.JSON_PROPERTY_TABLE_URI);

    // Validate the commit info object
    if (commit.getCommitInfo() != null) {
      validateCommitInfo(commit.getCommitInfo());
      if (commit.getMetadata() != null) {
        DeltaMetadata metadata = commit.getMetadata();
        Optional<Map<String, String>> propertiesOpt =
            Optional.ofNullable(metadata.getProperties())
                .map(DeltaCommitMetadataProperties::getProperties);
        boolean hasProperties = propertiesOpt.map(p -> !p.isEmpty()).orElse(false);
        ColumnInfos schema = metadata.getSchema();
        boolean hasSchema =
            schema != null && schema.getColumns() != null && !schema.getColumns().isEmpty();

        if (metadata.getDescription() == null && !hasProperties && !hasSchema) {
          // metadata should only be set when there is an actual change in metadata.
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT,
              schema != null
                  ? "metadata.schema must contain at least one column"
                  : "At least one of description, properties, or schema must be set in"
                      + " commit.metadata");
        }
        if (metadata.getProperties() != null) {
          UcManagedDeltaContract.validateTableIdProperty(
              metadata.getProperties().getProperties(), commit.getTableId());
        }
        if (hasSchema) {
          List<ColumnInfo> columns = schema.getColumns();
          for (int i = 0; i < columns.size(); i++) {
            try {
              ColumnUtils.validateRequiredFields(columns.get(i));
            } catch (BaseException e) {
              throw new BaseException(
                  e.getErrorCode(), "metadata.schema.columns[" + i + "]: " + e.getMessage(), e);
            }
          }
        }
      }
    } else {
      // If commit info is null, then it should be a backfill only commit
      if (commit.getLatestBackfilledVersion() == null) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT,
            "Either commit_info or latest_backfilled_version must be defined");
      }
      if (commit.getMetadata() != null) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT, "metadata shouldn't be set for backfill only commit");
      }
      if (commit.getUniform() != null) {
        throw new BaseException(ErrorCode.INVALID_ARGUMENT, UNIFORM_WITHOUT_COMMIT_MESSAGE);
      }
    }
  }

  /**
   * Rejects a new commit whose {@code metadata.schema} has no columns. Any schema replaces the
   * stored columns, so one without columns would delete them all. Runs after taken versions are
   * settled, preserving existing replay and conflict handling.
   */
  private static void validateMetadataSchemaForNewCommit(DeltaMetadata metadata) {
    if (metadata != null && metadata.getSchema() != null) {
      List<ColumnInfo> columns = metadata.getSchema().getColumns();
      ValidationUtils.checkArgument(
          columns != null && !columns.isEmpty(),
          "metadata.schema must contain at least one column");
    }
  }

  /**
   * Validates the 5 required fields of a commit-info block (version, timestamp, file name, file
   * size, file modification timestamp). Shared by {@link #validateCommit} (UC REST) and {@link
   * #applyCommitAndBackfillInSession} (Delta update path, via {@code toUcCommitInfo} first).
   */
  private static void validateCommitInfo(DeltaCommitInfo commitInfo) {
    ValidationUtils.checkArgument(
        commitInfo.getVersion() != null && commitInfo.getVersion() > 0,
        "Field must be positive: %s",
        DeltaCommitInfo.JSON_PROPERTY_VERSION);
    ValidationUtils.checkArgument(
        commitInfo.getTimestamp() != null && commitInfo.getTimestamp() > 0,
        "Field must be positive: %s",
        DeltaCommitInfo.JSON_PROPERTY_TIMESTAMP);
    ValidationUtils.checkArgument(
        commitInfo.getFileName() != null && !commitInfo.getFileName().isEmpty(),
        "Field can not be empty: %s",
        DeltaCommitInfo.JSON_PROPERTY_FILE_NAME);
    // The file name is client-supplied and the server later builds the staged-commit path it reads
    // from it (_delta_log/_staged_commits/<fileName>). Require a single path segment so a name like
    // "../<v>.json" cannot traverse out of that directory.
    String fileName = commitInfo.getFileName();
    ValidationUtils.checkArgument(
        !fileName.contains("/")
            && !fileName.contains("\\")
            && !fileName.equals(".")
            && !fileName.equals(".."),
        "Field must be a single file name without path separators: %s",
        DeltaCommitInfo.JSON_PROPERTY_FILE_NAME);
    ValidationUtils.checkArgument(
        commitInfo.getFileSize() != null && commitInfo.getFileSize() > 0,
        "Field must be positive: %s",
        DeltaCommitInfo.JSON_PROPERTY_FILE_SIZE);
    ValidationUtils.checkArgument(
        commitInfo.getFileModificationTimestamp() != null
            && commitInfo.getFileModificationTimestamp() > 0,
        "Field must be positive: %s",
        DeltaCommitInfo.JSON_PROPERTY_FILE_MODIFICATION_TIMESTAMP);
  }

  /**
   * Validates that a table is eligible for Delta commits.
   *
   * <p>For a table to support Delta commits, it must:
   *
   * <ul>
   *   <li>Be a managed table (not external)
   *   <li>Use the Delta data source format
   *   <li>Have a valid URI/URL defined
   * </ul>
   *
   * @param tableInfoDAO the table information data access object to validate
   * @throws BaseException if the table doesn't meet requirements for Delta commits
   */
  private static void validateTable(TableInfoDAO tableInfoDAO) {
    ValidationUtils.checkArgument(
        tableInfoDAO.getType() != null
            && tableInfoDAO.getType().equals(TableType.MANAGED.toString()),
        "Only managed tables are supported for Delta commits");
    ValidationUtils.checkArgument(
        tableInfoDAO.getDataSourceFormat() != null
            && tableInfoDAO.getDataSourceFormat().equals(DataSourceFormat.DELTA.toString()),
        "Only delta tables are supported for Delta commits");
    if (tableInfoDAO.getUrl() == null) {
      throw new BaseException(
          ErrorCode.DATA_LOSS, "Managed table doesn't have a URI: " + tableInfoDAO.getId());
    }
  }

  /**
   * Validate that the table is eligible for the commit and the commit's table URI matches.
   *
   * <ul>
   *   <li>Table eligibility ({@link #validateTable}: MANAGED + DELTA + non-null URL).
   *   <li>Table URI equality: the URI in the commit must match the registered table URL after
   *       normalization.
   *   <li>UniForm subpath: when {@code uniformFields} is present, its {@code metadata-location}
   *       must be a subpath of the table's storage root.
   *   <li>UniForm property/block consistency via {@link #validateUniformMetadataPresence}, only
   *       when the request adds a commit. A backfill-only request converts nothing, so it carries
   *       no uniform block even on a UniForm table.
   * </ul>
   *
   * <p>{@code uniformFields} is the already-validated, already-normalized output of {@link
   * DeltaUniformUtils#getUniformFields(DeltaCommit)}; this method only does the table-aware checks.
   */
  private static void validateTableForCommit(
      Session session,
      DeltaCommit commit,
      TableInfoDAO tableInfoDAO,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields) {
    validateTable(tableInfoDAO);
    NormalizedURL commitTableUri = NormalizedURL.from(commit.getTableUri());
    NormalizedURL tableUri = NormalizedURL.from(tableInfoDAO.getUrl());
    ValidationUtils.checkArgument(
        commitTableUri.equals(tableUri),
        "Table URI in commit %s does not match the table path %s",
        commit.getTableUri(),
        tableInfoDAO.getUrl());
    uniformFields.ifPresent(
        uf ->
            DeltaUniformUtils.requireMetadataLocationSubpath(
                uf.metadataLocation(), tableUri, DeltaUniformUtils.FieldNames.UC_REST));
    // validateCommit has already rejected a uniform block on a request without a commit.
    if (commit.getCommitInfo() != null) {
      validateUniformMetadataPresence(session, commit, tableInfoDAO);
    }
  }

  /**
   * Validates the presence of uniform metadata inside commit. If the table has UniForm enabled
   * after incoming commit, uniform metadata must exist inside commit Otherwise, if the table
   * doesn't have UniForm enabled after incoming commit, uniform metadata must not exist inside
   * commit
   *
   * @param session the Hibernate session for database operations
   * @param commit the commit request that may contain uniform metadata
   * @param tableInfoDAO the table information data access object
   * @throws BaseException if validation is violated
   */
  private static void validateUniformMetadataPresence(
      Session session, DeltaCommit commit, TableInfoDAO tableInfoDAO) {
    Map<String, String> effectiveProperties;
    // When properties are not null inside commit metadata, the incoming commit would update
    // table properties
    if (commit.getMetadata() != null && commit.getMetadata().getProperties() != null) {
      effectiveProperties =
          Optional.ofNullable(commit.getMetadata().getProperties().getProperties())
              .orElse(Collections.emptyMap());
    } else {
      // Incoming commit doesn't update table properties. Get current table properties from database
      List<PropertyDAO> properties =
          PropertyRepository.findProperties(session, tableInfoDAO.getId(), Constants.TABLE);
      effectiveProperties = PropertyDAO.toMap(properties);
    }
    DeltaUniformUtils.validateConsistency(effectiveProperties, commit.getUniform() != null);
  }

  /**
   * Permanently deletes all commits associated with a table. This method is called when a table is
   * being deleted.
   *
   * <p>The method performs batch deletions with retries to handle tables that may have accumulated
   * more commits than the normal limit. It logs errors if the deletion exceeds expected thresholds
   * or fails to complete.
   *
   * @param session the Hibernate session for database operations
   * @param tableId the unique identifier of the table whose commits should be deleted
   */
  public void permanentlyDeleteTableCommits(Session session, UUID tableId) {
    boolean allDeleted = false;
    int numDeleted = 0;
    for (int i = 0; i < MAX_DELETE_BATCHES; i++) {
      int deleted = deleteCommits(session, tableId);
      numDeleted += deleted;
      if (deleted < NUM_COMMITS_PER_BATCH) {
        allDeleted = true;
        break;
      }
    }
    // Retained backfilled rows are expected here, so the live-window limit is not the yardstick:
    // only a table that outgrew the retention window is worth reporting.
    // Retention keeps versions [B - RETAINED, B], one more than RETAINED, plus the live window.
    if (numDeleted > NUM_BACKFILLED_COMMITS_RETAINED + 1 + MAX_NUM_COMMITS_PER_TABLE) {
      LOGGER.error(
          "Purged {} commits for table {}, which exceeds the retained commit window",
          numDeleted,
          tableId);
    }
    if (!allDeleted) {
      LOGGER.error(
          "Failed to purge all commits for table {} after {} batches", tableId, MAX_DELETE_BATCHES);
    }
  }
}
