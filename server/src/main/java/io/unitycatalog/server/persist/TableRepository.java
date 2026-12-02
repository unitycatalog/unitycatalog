package io.unitycatalog.server.persist;

import static java.sql.Connection.TRANSACTION_READ_COMMITTED;
import static java.sql.Connection.TRANSACTION_REPEATABLE_READ;
import static java.sql.Connection.TRANSACTION_SERIALIZABLE;

import io.unitycatalog.server.delta.model.DeltaCommit;
import io.unitycatalog.server.delta.model.DeltaLoadTableResponse;
import io.unitycatalog.server.delta.model.DeltaMaintenanceOperation;
import io.unitycatalog.server.delta.model.DeltaStructType;
import io.unitycatalog.server.delta.model.DeltaTableMetadata;
import io.unitycatalog.server.delta.model.DeltaTableType;
import io.unitycatalog.server.delta.model.DeltaUniformMetadata;
import io.unitycatalog.server.delta.model.DeltaUniformMetadataIceberg;
import io.unitycatalog.server.delta.model.DeltaUpdateTableRequest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.DependencyList;
import io.unitycatalog.server.model.ListTablesResponse;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateTable;
import io.unitycatalog.server.model.ViewCreationContext;
import io.unitycatalog.server.observability.TableMetrics;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.DeltaCommitDAO;
import io.unitycatalog.server.persist.dao.DependencyDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.service.delta.DeltaUniformUtils;
import io.unitycatalog.server.service.delta.DeltaUpdateTableMapper;
import io.unitycatalog.server.service.delta.UcManagedDeltaContract;
import io.unitycatalog.server.service.iceberg.ViewMetadataService;
import io.unitycatalog.server.utils.ColumnUtils;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.view.ViewMetadata;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TableRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(TableRepository.class);
  private final SessionFactory sessionFactory;
  private final Repositories repositories;
  private final ServerProperties serverProperties;
  private final TableMetrics tableMetrics;
  private static final PagedListingHelper<TableInfoDAO> LISTING_HELPER =
      new PagedListingHelper<>(TableInfoDAO.class);

  public TableRepository(
      Repositories repositories,
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      UnityCatalogMetrics metrics) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
    this.serverProperties = serverProperties;
    this.tableMetrics = Objects.requireNonNull(metrics, "metrics").getTables();
  }

  /**
   * Returned by {@link #getStorageLocationForTableOrStagingTable} so callers (today the temp-creds
   * service) can vend and gate from a single DB read. Staging rows project as MANAGED because they
   * always finalize to MANAGED Delta.
   */
  public record TableStorageLocationInfo(NormalizedURL url, TableType tableType) {}

  /** Detached catalog state needed to load or commit an Iceberg metadata file. */
  public record IcebergTableState(
      UUID tableId,
      DataSourceFormat dataSourceFormat,
      String metadataLocation,
      String storageLocation) {}

  /**
   * Retrieves the storage location for a table or staging table by its ID, plus the table type.
   * Staging tables are counted as Managed tables too. First attempts to find a regular table with
   * the given ID, then falls back to searching for a staging table if no regular table is found.
   * NOTE: This function is specially needed by generateTemporaryTableCredential during the short
   * window when a staging table is just created and the initial data is being written but before
   * the actual table is already created. Reading of a staging table is not a common supplemental of
   * an actual table but only a special case.
   *
   * @param tableId the ID of the table or staging table
   * @return the normalized URL of the storage location, plus table type. Both in
   *     TableStorageLocationInfo
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if neither a table nor staging table is
   *     found with the given ID
   */
  public TableStorageLocationInfo getStorageLocationForTableOrStagingTable(UUID tableId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          LOGGER.debug("Getting storage location of table by id: {}", tableId);
          TableInfoDAO tableInfoDAO = session.get(TableInfoDAO.class, tableId);
          if (tableInfoDAO != null) {
            return new TableStorageLocationInfo(
                NormalizedURL.from(tableInfoDAO.getUrl()),
                TableType.fromValue(tableInfoDAO.getType()));
          }

          LOGGER.debug("Getting storage location of staging table by id: {}", tableId);
          StagingTableDAO stagingTableDAO = session.get(StagingTableDAO.class, tableId);
          if (stagingTableDAO != null) {
            // Staging rows always become MANAGED Delta on finalize, so project them as MANAGED.
            return new TableStorageLocationInfo(
                NormalizedURL.from(stagingTableDAO.getStagingLocation()), TableType.MANAGED);
          }
          throw new BaseException(
              ErrorCode.TABLE_NOT_FOUND,
              "Neither table nor staging table found with id: " + tableId);
        },
        "Failed to get storage location of table or staging table",
        /* readOnly= */ true);
  }

  /**
   * Looks up the storage location for a regular table by its three-part name. Only reads what the
   * caller actually needs (the storage URL) rather than hydrating the full {@link TableInfo} with
   * columns and properties. Accepts the three parts separately so callers don't have to round-trip
   * them through a dotted string that the repo would immediately split again.
   *
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no table exists at the given name.
   */
  public NormalizedURL getTableStorageLocation(String catalog, String schema, String table) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = findTableOrThrow(session, catalog, schema, table);
          return NormalizedURL.from(dao.getUrl());
        },
        "Failed to get storage location of table " + catalog + "." + schema + "." + table,
        /* readOnly= */ true);
  }

  /**
   * Looks up a regular table by its three-part name and returns its DAO, without hydrating the full
   * {@link TableInfo} with columns and properties. The DAO is detached (the read-only transaction
   * closes before returning), so callers must not touch lazy associations.
   *
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no table exists at the given name.
   */
  public TableInfoDAO findTableOrThrow(String catalog, String schema, String table) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> findTableOrThrow(session, catalog, schema, table),
        "Failed to find table " + catalog + "." + schema + "." + table,
        /* readOnly= */ true);
  }

  /**
   * Looks up the storage location for a staging table by ID. Unlike {@link
   * #getStorageLocationForTableOrStagingTable}, this rejects regular table UUIDs so endpoints
   * scoped to staging tables don't silently accept regular-table inputs.
   *
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no staging table exists with this ID.
   */
  public NormalizedURL getStagingTableStorageLocation(UUID stagingTableId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          LOGGER.debug("Getting storage location of staging table by id: {}", stagingTableId);
          StagingTableDAO stagingTableDAO = session.get(StagingTableDAO.class, stagingTableId);
          if (stagingTableDAO == null) {
            throw new BaseException(
                ErrorCode.TABLE_NOT_FOUND, "Staging table not found with id: " + stagingTableId);
          }
          return NormalizedURL.from(stagingTableDAO.getStagingLocation());
        },
        "Failed to get storage location of staging table",
        /* readOnly= */ true);
  }

  /**
   * Retrieves the schema ID and catalog ID for a table or staging table by its ID. First attempts
   * to get IDs associated with a regular table with the given ID, then falls back to searching for
   * a staging table if no regular table is found. NOTE: Similar to
   * getStorageLocationForTableOrStagingTable, this function is specially needed by KeyMapper during
   * authorization of generateTemporaryTableCredential. Reading of a staging table is not a common
   * supplemental of an actual table but only a special case.
   *
   * @param tableId the UUID of the table or staging table
   * @return a Pair containing the catalog ID (left) and schema ID (right)
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if neither a table nor staging table is
   *     found with the given ID
   * @throws BaseException with ErrorCode.SCHEMA_NOT_FOUND if the associated schema is not found
   */
  public Pair<UUID, UUID> getCatalogSchemaIdsByTableOrStagingTableId(UUID tableId) {
    LOGGER.debug("Getting catalog&schema id by table or staging table id: {}", tableId);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO tableInfoDAO = session.get(TableInfoDAO.class, tableId);

          UUID schemaId;
          if (tableInfoDAO != null) {
            schemaId = tableInfoDAO.getSchemaId();
          } else {
            // Table not found, try to find a staging table instead
            StagingTableDAO stagingTableDAO = session.get(StagingTableDAO.class, tableId);
            if (stagingTableDAO == null) {
              throw new BaseException(
                  ErrorCode.TABLE_NOT_FOUND,
                  "Neither table nor staging table found with id: " + tableId);
            }
            schemaId = stagingTableDAO.getSchemaId();
          }

          SchemaInfoDAO schemaInfoDAO = session.get(SchemaInfoDAO.class, schemaId);
          if (schemaInfoDAO == null) {
            throw new BaseException(
                ErrorCode.SCHEMA_NOT_FOUND, "Schema not found with id: " + schemaId);
          }

          return Pair.of(schemaInfoDAO.getCatalogId(), schemaId);
        },
        "Failed to get table or staging table by ID",
        /* readOnly= */ true);
  }

  public TableInfo getTable(String fullName) {
    LOGGER.debug("Getting table: {}", fullName);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          String[] parts =
              ValidationUtils.splitFullName(fullName, 3, "Invalid table name: " + fullName);
          String catalogName = parts[0];
          String schemaName = parts[1];
          String tableName = parts[2];
          TableInfoDAO tableInfoDAO = findTableOrThrow(session, catalogName, schemaName, tableName);
          TableInfo tableInfo = tableWithProperties(session, tableInfoDAO, catalogName, schemaName);
          RepositoryUtils.attachDependencies(
              tableInfo, tableInfoDAO, session, repositories.getDependencyRepository());
          return tableInfo;
        },
        "Failed to get table",
        /* readOnly= */ true);
  }

  /**
   * Load a table for the UC Delta API in a single REPEATABLE_READ transaction.
   *
   * <p>Returns a {@link DeltaLoadTableResponse} containing:
   *
   * <ul>
   *   <li>Table metadata (format, type, location, columns, partition columns, properties)
   *   <li>Unbackfilled commits (managed Delta tables only; empty for external tables)
   *   <li>Uniform metadata (Iceberg location/version if present)
   * </ul>
   *
   * <p>Column parsing is best-effort: corrupt typeJson data yields an empty schema rather than
   * failing the entire response.
   */
  public DeltaLoadTableResponse loadTableForDelta(String catalog, String schema, String table) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = findTableOrThrow(session, catalog, schema, table);
          requireDeltaTable(dao, catalog, schema, table);
          return buildLoadTableResponse(session, dao, Optional.empty(), catalog, schema, table);
        },
        "Failed to load table",
        /* readOnly= */ true,
        Optional.of(TRANSACTION_REPEATABLE_READ));
  }

  /**
   * Apply a {@link DeltaUpdateTableRequest} in a single write transaction and return the refreshed
   * {@link DeltaLoadTableResponse}. Covers both pure metadata edits (set/remove-properties,
   * set-protocol, set-columns, set-partition-columns, set-table-comment,
   * set/remove-domain-metadata, update-metadata-snapshot-version) and CCv2 commit-log writes
   * (add-commit + optional uniform metadata, set-latest-backfilled-version) -- the latter route
   * through {@link DeltaCommitRepository#applyCommitAndBackfillInSession} so the commit-log
   * progression matches the UC REST commit path.
   *
   * <p>The transaction makes exactly one {@code uc_properties} read (via {@link
   * MutablePropertyMap#load}): all property-touching actions mutate the in-memory map, and a single
   * diff-flush at the end applies only the keys that actually changed. Request classification runs
   * before opening the transaction (see {@link DeltaUpdateTableMapper#collectRequest}).
   *
   * <p>Requirement checks straddle the apply: {@code assert-table-uuid} up front, then the request
   * is applied, then {@code assert-etag} (against the pre-apply etag). A resend of an
   * already-accepted commit throws {@link DeltaCommitRepository.CommitAlreadyAcceptedException}
   * from within the apply, which rolls the transaction back to a no-op; it is caught here and the
   * current table state is returned as success. Because the throw unwinds before the {@code
   * assert-etag} check, a replay carrying a now-stale etag still succeeds.
   *
   * <p>The DAO's {@code updatedAt}/{@code updatedBy} advance at the end only when the request
   * changes catalog-visible metadata; data-only commits and backfill notifications leave them
   * untouched.
   */
  public DeltaLoadTableResponse updateTableForDelta(
      String catalog, String schema, String table, DeltaUpdateTableRequest request) {
    try {
      // The backfill HEAD runs between transactions: the first attempt rolls back once it knows
      // the version range, and the retry flags the range after the files have been checked.
      return repositories
          .getDeltaCommitRepository()
          .withPublishedCommitVerification(
              filesChecked ->
                  updateTableForDeltaInTransaction(catalog, schema, table, request, filesChecked));
    } catch (DeltaCommitRepository.CommitAlreadyAcceptedException e) {
      // Idempotent replay: the transaction rolled back to a no-op. Return the current table state
      // (a fresh read, since the rolled-back transaction produced no response).
      return loadTableForDelta(catalog, schema, table);
    } catch (DeltaCommitRepository.CommitContentCheckRequiredException e) {
      // Version no longer retained, so the DB couldn't decide: settle it out of the (rolled-back)
      // transaction by comparing file content. A match is a no-op success (return current state);
      // a difference throws a conflict.
      DeltaCommitRepository.verifyContentReplayOrThrowConflict(repositories.getFileOperations(), e);
      return loadTableForDelta(catalog, schema, table);
    }
  }

  private DeltaLoadTableResponse updateTableForDeltaInTransaction(
      String catalog,
      String schema,
      String table,
      DeltaUpdateTableRequest request,
      boolean filesChecked) {
    DeltaUpdateTableMapper.CollectedRequest collected =
        DeltaUpdateTableMapper.collectRequest(request);
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    String tableFullName = catalog + "." + schema + "." + table;
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = findTableOrThrow(session, catalog, schema, table);
          requireDeltaTable(dao, catalog, schema, table);
          RepositoryUtils.lockTableForCommit(
              session,
              dao,
              dao.getId(),
              Optional.of(tableFullName),
              ErrorCode.COMMIT_STATE_UNKNOWN);
          // assert-table-uuid is stable identity, so check it up front. assert-etag is deferred to
          // after the apply, captured here against pre-apply state: a commit advances the etag, and
          // an idempotent replay must bypass the etag entirely (it throws mid-apply and rolls back
          // before the deferred check runs).
          DeltaUpdateTableMapper.checkTableUuidRequirement(dao, collected);
          String preApplyEtag = DeltaUpdateTableMapper.computeEtag(dao);
          MutablePropertyMap properties = MutablePropertyMap.load(session, dao.getId());
          boolean hadUniformMetadata = dao.getIcebergMetadataLocation() != null;
          // The request is validated against the table's current state, which would wrongly
          // reject a replay of an add-commit whose changes a later commit superseded. Settle a
          // taken add-commit version first, so the replay or conflict is reported as the commit
          // path would. The commit log head read here is reused by the commit below. Only
          // MANAGED tables take commits; others reach the mapper's MANAGED check unchanged.
          Optional<List<DeltaCommitDAO>> newestCommits =
              collected
                  .updates()
                  .addCommitInfo()
                  .filter(ci -> TableType.MANAGED.toString().equals(dao.getType()))
                  .map(
                      ci ->
                          repositories
                              .getDeltaCommitRepository()
                              .readNewestCommitsOrThrowIfTaken(session, dao, ci));
          // The commit path throws CommitAlreadyAcceptedException on an idempotent replay (caught
          // in updateTableForDelta); everything applied above is rolled back with it.
          DeltaUpdateTableMapper.applyUpdates(session, dao, properties, collected, serverProperties)
              .ifPresent(
                  d ->
                      repositories
                          .getDeltaCommitRepository()
                          .applyCommitAndBackfillInSession(
                              session,
                              dao,
                              d.commit(),
                              d.uniformFields(),
                              d.latestBackfilledVersion(),
                              newestCommits,
                              filesChecked));
          // Non-replay only (a replay already threw out): enforce assert-etag against pre-apply
          // state, rolling back the applied changes on mismatch.
          DeltaUpdateTableMapper.checkEtagRequirement(preApplyEtag, collected);
          properties.flush(session, dao.getId());
          // updatedAt/updatedBy track the last change to the table's catalog-visible metadata.
          // Data-only add-commit and backfill-only requests change no metadata, so they must
          // not advance these fields unless they cleared stale UniForm metadata.
          boolean clearedUniformMetadata =
              hadUniformMetadata && dao.getIcebergMetadataLocation() == null;
          if (collected.updates().changesTableMetadata() || clearedUniformMetadata) {
            dao.setUpdatedAt(new Date());
            dao.setUpdatedBy(callerId);
          }
          session.merge(dao);
          session.flush();
          return buildLoadTableResponse(
              session, dao, Optional.of(properties.asMap()), catalog, schema, table);
        },
        "Failed to update table " + tableFullName,
        /* readOnly= */ false);
  }

  /**
   * Reject non-Delta entries (metric views, parquet, etc.) at the Delta REST surface so downstream
   * Delta-shaped reads don't throw misleading errors, and so update-path mutations can't commit
   * against a row whose response would then fail on the way out. Sibling guard to {@code
   * DeltaCommitRepository.validateTable}.
   */
  private static void requireDeltaTable(
      TableInfoDAO dao, String catalog, String schema, String table) {
    if (dao.getDataSourceFormat() == null
        || !DataSourceFormat.DELTA.toString().equals(dao.getDataSourceFormat())) {
      throw new BaseException(
          ErrorCode.UNSUPPORTED_TABLE_FORMAT,
          "Table is not a Delta table: " + catalog + "." + schema + "." + table);
    }
  }

  /**
   * Build a {@link DeltaLoadTableResponse} from an already-loaded {@link TableInfoDAO}. Shared by
   * {@link #loadTableForDelta}, {@link #createTableForDelta}, and {@link #updateTableForDelta} so
   * the post-mutation DAO → response assembly stays in one place.
   *
   * @param properties when present, the caller-provided property map is reused for the response;
   *     when empty, we re-read from the DB. The update path already loaded and mutated properties
   *     via {@link MutablePropertyMap} and passes the post-flush view in, saving a query.
   */
  private DeltaLoadTableResponse buildLoadTableResponse(
      Session session,
      TableInfoDAO dao,
      Optional<Map<String, String>> properties,
      String catalog,
      String schema,
      String table) {
    Map<String, String> props =
        properties.orElseGet(
            () ->
                PropertyDAO.toMap(
                    PropertyRepository.findProperties(session, dao.getId(), Constants.TABLE)));
    DeltaTableMetadata metadata = buildTableMetadata(dao, props, catalog, schema, table);

    DeltaLoadTableResponse response = new DeltaLoadTableResponse();
    response.setMetadata(metadata);

    // Commits (managed Delta tables only)
    if (TableType.MANAGED.toString().equals(dao.getType())
        && DataSourceFormat.DELTA.toString().equals(dao.getDataSourceFormat())) {
      populateCommitsForDelta(
          response, repositories.getDeltaCommitRepository(), session, dao.getId());
    }
    response.setAllowedMaintenanceOperations(
        List.of(
            DeltaMaintenanceOperation.DATA_REORGANIZATION,
            DeltaMaintenanceOperation.DATA_CLEANUP,
            DeltaMaintenanceOperation.METADATA_CLEANUP));

    populateUniformMetadata(response, dao);

    return response;
  }

  private DeltaTableMetadata buildTableMetadata(
      TableInfoDAO dao,
      Map<String, String> properties,
      String catalog,
      String schema,
      String table) {
    DeltaTableMetadata metadata = new DeltaTableMetadata();
    metadata.setEtag(DeltaUpdateTableMapper.computeEtag(dao));
    metadata.setTableType(toDeltaTableType(dao.getType()));
    metadata.setTableUuid(dao.getId());
    metadata.setLocation(NormalizedURL.normalize(dao.getUrl()));
    metadata.setCreatedTime(dao.getCreatedAt() != null ? dao.getCreatedAt().getTime() : null);
    metadata.setUpdatedTime(dao.getUpdatedAt() != null ? dao.getUpdatedAt().getTime() : null);

    // Columns -- best-effort; corrupt data should not fail the entire response
    DeltaStructType emptySchema = new DeltaStructType().fields(List.of());
    List<ColumnInfo> cols = List.of();
    try {
      cols = ColumnInfoDAO.toList(dao.getColumns());
      if (cols != null && !cols.isEmpty()) {
        metadata.setColumns(
            new DeltaStructType().fields(cols.stream().map(ColumnUtils::toStructField).toList()));
      } else {
        metadata.setColumns(emptySchema);
      }
    } catch (Exception e) {
      LOGGER.warn(
          "Failed to parse columns for table {}.{}.{}, returning empty schema",
          catalog,
          schema,
          table,
          e);
      metadata.setColumns(emptySchema);
    }

    populatePartitionColumns(metadata, cols, catalog, schema, table);

    metadata.setProperties(properties);

    // last-commit-version and last-commit-timestamp track only metadata-changing commits
    // (delta.lastUpdateVersion / delta.lastCommitTimestamp) and are written by the commit path.
    // They are distinct from CommitQueryResult.latestTableVersion, which advances on every
    // commit including data-only ones. Reading from table properties preserves that distinction.
    parseLongProperty(properties, TableProperties.LAST_UPDATE_VERSION)
        .ifPresent(metadata::setLastCommitVersion);
    parseLongProperty(properties, TableProperties.LAST_COMMIT_TIMESTAMP)
        .ifPresent(metadata::setLastCommitTimestampMs);

    return metadata;
  }

  private static void populatePartitionColumns(
      DeltaTableMetadata metadata,
      List<ColumnInfo> cols,
      String catalog,
      String schema,
      String table) {
    List<ColumnInfo> partitionInfos =
        cols.stream()
            .filter(c -> c.getPartitionIndex() != null)
            .sorted(Comparator.comparingInt(ColumnInfo::getPartitionIndex))
            .toList();
    for (int i = 0; i < partitionInfos.size(); i++) {
      if (partitionInfos.get(i).getPartitionIndex() != i) {
        // Non-contiguous indices mean the persisted partition spec is corrupt. Emit an empty
        // partition list rather than a possibly-partial one the client can't reconcile.
        LOGGER.warn(
            "Table {}.{}.{} has invalid partition indices, expected {} but got {}; "
                + "emitting empty partition columns",
            catalog,
            schema,
            table,
            i,
            partitionInfos.get(i).getPartitionIndex());
        metadata.setPartitionColumns(List.of());
        return;
      }
    }
    metadata.setPartitionColumns(partitionInfos.stream().map(ColumnInfo::getName).toList());
  }

  private static Optional<Long> parseLongProperty(Map<String, String> props, String key) {
    String value = props.get(key);
    if (value == null) {
      return Optional.empty();
    }
    try {
      return Optional.of(Long.parseLong(value));
    } catch (NumberFormatException e) {
      LOGGER.warn("Invalid long value for property {}: {}", key, value);
      return Optional.empty();
    }
  }

  /** Populate unbackfilled commits from DeltaCommitRepository into the response. */
  private static void populateCommitsForDelta(
      DeltaLoadTableResponse response,
      DeltaCommitRepository commitRepo,
      Session session,
      UUID tableId) {
    DeltaCommitRepository.CommitQueryResult result =
        commitRepo.getUnbackfilledCommits(session, tableId);
    response.setLatestTableVersion(result.latestTableVersion());

    List<DeltaCommit> commits =
        result.commits().stream()
            .map(
                c ->
                    new DeltaCommit()
                        .version(c.getCommitVersion())
                        .timestamp(c.getCommitTimestamp().getTime())
                        .fileName(c.getCommitFilename())
                        .fileSize(c.getCommitFilesize())
                        .fileModificationTimestamp(
                            c.getCommitFileModificationTimestamp().getTime()))
            .toList();
    response.setCommits(commits);
  }

  private static void populateUniformMetadata(DeltaLoadTableResponse response, TableInfoDAO dao) {
    String uniformLocation = dao.getIcebergMetadataLocation();
    if (uniformLocation == null) {
      return;
    }
    DeltaUniformMetadataIceberg iceberg =
        new DeltaUniformMetadataIceberg().metadataLocation(uniformLocation);
    if (dao.getUniformIcebergConvertedDeltaVersion() != null) {
      iceberg.convertedDeltaVersion(dao.getUniformIcebergConvertedDeltaVersion());
    }
    if (dao.getUniformIcebergConvertedDeltaTimestamp() != null) {
      iceberg.convertedDeltaTimestamp(dao.getUniformIcebergConvertedDeltaTimestamp().getTime());
    }
    response.setUniform(new DeltaUniformMetadata().iceberg(iceberg));
  }

  private static DeltaTableType toDeltaTableType(String value) {
    return DeltaTableType.fromValue(value);
  }

  public IcebergTableState getIcebergTableState(
      String catalogName, String schemaName, String tableName) {
    return getIcebergTableState(catalogName, schemaName, tableName, dao -> {});
  }

  public IcebergTableState getNativeIcebergTableState(
      String catalogName, String schemaName, String tableName) {
    return getIcebergTableState(
        catalogName,
        schemaName,
        tableName,
        dao -> {
          if (!DataSourceFormat.ICEBERG.getValue().equals(dao.getDataSourceFormat())) {
            throw new BaseException(
                ErrorCode.INVALID_ARGUMENT,
                "Table is not a native Iceberg table and cannot be committed to via the Iceberg"
                    + " REST catalog: "
                    + catalogName
                    + "."
                    + schemaName
                    + "."
                    + tableName);
          }
        });
  }

  /**
   * Returns the managed Iceberg table state to read before attempting unregister.
   *
   * @return state with ICEBERG format and a non-null metadata location
   * @throws BaseException with INVALID_ARGUMENT for other table types, or TABLE_NOT_FOUND if the
   *     table or its metadata location is absent
   */
  public IcebergTableState getManagedIcebergTableState(
      String catalogName, String schemaName, String tableName) {
    return getIcebergTableState(
        catalogName,
        schemaName,
        tableName,
        dao -> requireManagedIcebergTable(dao, catalogName, schemaName, tableName));
  }

  private IcebergTableState getIcebergTableState(
      String catalogName, String schemaName, String tableName, Consumer<TableInfoDAO> check) {
    String fullName = catalogName + "." + schemaName + "." + tableName;
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = findTableOrThrow(session, catalogName, schemaName, tableName);
          check.accept(dao);
          DataSourceFormat dataSourceFormat =
              dao.getDataSourceFormat() == null
                  ? null
                  : DataSourceFormat.fromValue(dao.getDataSourceFormat());
          return new IcebergTableState(
              dao.getId(), dataSourceFormat, dao.getIcebergMetadataLocation(), dao.getUrl());
        },
        "Failed to load Iceberg table state for " + fullName,
        /* readOnly= */ true);
  }

  /**
   * Commits a native Iceberg table's metadata pointer, UC columns, and UC properties in one locked
   * transaction. This is the linearization point of an Iceberg REST commit: the metadata file for
   * {@code newMetadataLocation} is written by the caller before this method runs, and the update
   * only succeeds when the stored location still matches {@code expectedMetadataLocation}. A
   * mismatch means a concurrent commit won and surfaces as {@link
   * ErrorCode#UPDATE_REQUIREMENT_CONFLICT} so the caller can translate it into an Iceberg {@code
   * CommitFailedException}.
   *
   * <p>Only tables with {@link DataSourceFormat#ICEBERG} can be committed to: UniForm-enabled Delta
   * tables also carry a uniform metadata location, but their Iceberg metadata is derived from the
   * Delta log and stays read-only through this API.
   */
  public void commitIcebergTable(
      String catalogName,
      String schemaName,
      String tableName,
      String expectedMetadataLocation,
      NormalizedURL newMetadataLocation,
      List<ColumnInfo> columns,
      Map<String, String> tableProperties) {
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    String fullName = catalogName + "." + schemaName + "." + tableName;
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = findTableOrThrow(session, catalogName, schemaName, tableName);
          if (!DataSourceFormat.ICEBERG.toString().equals(dao.getDataSourceFormat())) {
            throw new BaseException(
                ErrorCode.INVALID_ARGUMENT,
                "Table is not a native Iceberg table and cannot be committed to via the Iceberg"
                    + " REST catalog: "
                    + fullName);
          }
          // Iceberg gets a retryable conflict (409), not the Delta callers' unknown-outcome 500;
          // see RepositoryUtils.lockTableForCommit for why the metadata-location CAS makes it safe.
          RepositoryUtils.lockTableForCommit(
              session,
              dao,
              dao.getId(),
              Optional.of(fullName),
              ErrorCode.UPDATE_REQUIREMENT_CONFLICT);
          if (!Objects.equals(dao.getIcebergMetadataLocation(), expectedMetadataLocation)) {
            throw new BaseException(
                ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
                "Metadata location for "
                    + fullName
                    + " changed concurrently: expected "
                    + expectedMetadataLocation
                    + " but found "
                    + dao.getIcebergMetadataLocation());
          }
          List<ColumnInfoDAO> newColumns = ColumnInfoDAO.fromList(columns);
          newColumns.forEach(
              column -> {
                column.setId(UUID.randomUUID());
                column.setTable(dao);
              });
          dao.getColumns().clear();
          session.flush();
          dao.getColumns().addAll(newColumns);
          dao.setColumnCount(newColumns.size());

          MutablePropertyMap properties = MutablePropertyMap.load(session, dao.getId());
          // Native Iceberg metadata is the authoritative projection of UC-visible properties. A
          // commit therefore replaces the complete property set; server-owned properties must not
          // be persisted here because the next client snapshot would intentionally erase them.
          properties.removeAll(new ArrayList<>(properties.asMap().keySet()));
          properties.putAll(tableProperties);
          properties.flush(session, dao.getId());

          dao.setIcebergMetadataLocation(newMetadataLocation.toString());
          dao.setUpdatedAt(new Date());
          dao.setUpdatedBy(callerId);
          session.merge(dao);
          return null;
        },
        "Failed to update Iceberg metadata location for " + fullName,
        /* readOnly= */ false);
  }

  private TableInfoDAO findTableOrThrow(
      Session session, String catalogName, String schemaName, String tableName) {
    UUID schemaId =
        repositories.getSchemaRepository().getSchemaIdOrThrow(session, catalogName, schemaName);
    TableInfoDAO dao = findBySchemaIdAndName(session, schemaId, tableName);
    if (dao == null) {
      throw new BaseException(
          ErrorCode.TABLE_NOT_FOUND,
          "Table not found: " + catalogName + "." + schemaName + "." + tableName);
    }
    return dao;
  }

  public TableInfo createTable(CreateTable createTable) {
    requireNonIcebergFormat(createTable, "createTable");
    return createTableImpl(
        createTable, Optional.empty(), Optional.empty(), (session, dao, tableInfo) -> tableInfo);
  }

  public TableInfo createTableForIceberg(CreateTable createTable, NormalizedURL metadataLocation) {
    if (createTable.getDataSourceFormat() != DataSourceFormat.ICEBERG) {
      throw new BaseException(ErrorCode.INTERNAL, "createTableForIceberg requires ICEBERG format.");
    }
    return createTableImpl(
        createTable,
        Optional.empty(),
        Optional.of(metadataLocation),
        (session, dao, tableInfo) -> tableInfo);
  }

  // Native property APIs always use the TABLE scope; this scope is server-owned.
  private static final String ICEBERG_VIEW = "iceberg_view";

  private static boolean isIcebergView(Session session, UUID id) {
    return PropertyRepository.findProperties(session, id, ICEBERG_VIEW).stream()
        .anyMatch(p -> "origin".equals(p.getKey()) && "irc".equals(p.getValue()));
  }

  private TableInfo tableWithProperties(
      Session session, TableInfoDAO dao, String catalog, String schema) {
    Map<String, String> properties =
        PropertyDAO.toMap(PropertyRepository.findProperties(session, dao.getId(), Constants.TABLE));
    Map<String, String> state =
        TableType.VIEW.getValue().equals(dao.getType())
            ? PropertyDAO.toMap(
                PropertyRepository.findProperties(session, dao.getId(), ICEBERG_VIEW))
            : Map.of();
    return dao.toTableInfo(
            true,
            catalog,
            schema,
            viewCreationContext(TableType.valueOf(dao.getType()), schema, properties, state))
        .properties(properties);
  }

  private static ViewCreationContext viewCreationContext(
      TableType type, String schema, Map<String, String> properties, Map<String, String> state) {
    if (type != TableType.VIEW) {
      return null;
    }
    if (!"irc".equals(state.get("origin"))) {
      return nativeViewContext(properties, schema);
    }
    String namespace = state.get("default_namespace");
    if (namespace == null) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "View creation context is missing; recreate the view");
    }
    return new ViewCreationContext()
        .defaultCatalog(state.get("default_catalog"))
        .defaultNamespace(namespace.isEmpty() ? List.of() : List.of(namespace));
  }

  private static ViewCreationContext nativeViewContext(
      Map<String, String> properties, String schema) {
    if (properties == null || !properties.containsKey("view.catalogAndNamespace.numParts")) {
      return new ViewCreationContext().defaultNamespace(List.of(schema));
    }
    try {
      int count = Integer.parseInt(properties.get("view.catalogAndNamespace.numParts"));
      if (count == 0) {
        return null;
      }
      if (count < 0 || count > properties.size()) {
        throw new IllegalArgumentException("invalid context count");
      }
      var parts = new ArrayList<String>();
      for (int i = 0; i < count; i++) {
        String part = properties.get("view.catalogAndNamespace.part." + i);
        if (part == null || part.isEmpty()) {
          throw new IllegalArgumentException("missing context component");
        }
        parts.add(part);
      }
      return new ViewCreationContext()
          .defaultCatalog(parts.get(0))
          .defaultNamespace(parts.subList(1, parts.size()));
    } catch (IllegalArgumentException e) {
      // Keep native metadata readable; older connectors validate the original properties on load.
      LOGGER.warn("Invalid saved view creation context in schema {}", schema);
      return null;
    }
  }

  /** Create a view in the schema whose identity was authorized by the handler. */
  public TableInfo createViewForIceberg(
      CreateTable request,
      UUID expectedSchemaId,
      ViewCreationContext context,
      Map<String, String> versionState) {
    if (request.getTableType() != TableType.VIEW) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Expected an ordinary view");
    }
    return createTableImpl(
        request,
        Optional.empty(),
        Optional.empty(),
        (session, dao, info) -> {
          if (!dao.getSchemaId().equals(expectedSchemaId)) {
            throw new BaseException(
                ErrorCode.SCHEMA_NOT_FOUND,
                "Schema not found: " + request.getCatalogName() + "." + request.getSchemaName());
          }
          Map<String, String> state = new HashMap<>(versionState);
          state.put("origin", "irc");
          state.put(
              "default_namespace",
              context.getDefaultNamespace().isEmpty() ? "" : context.getDefaultNamespace().get(0));
          if (context.getDefaultCatalog() != null) {
            state.put("default_catalog", context.getDefaultCatalog());
          }
          PropertyDAO.from(state, dao.getId(), ICEBERG_VIEW).forEach(session::persist);
          return dao.toTableInfo(true, request.getCatalogName(), request.getSchemaName(), context)
              .properties(info.getProperties())
              .viewDependencies(info.getViewDependencies());
        });
  }

  /** Read the canonical ordinary view definition in one database snapshot. */
  public TableInfo getIcebergView(String catalog, String schema, String name) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO dao = findTableOrThrow(session, catalog, schema, name);
          if (!TableType.VIEW.getValue().equals(dao.getType())) {
            throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "View does not exist: " + name);
          }
          Map<String, String> properties =
              PropertyDAO.toMap(
                  PropertyRepository.findProperties(session, dao.getId(), Constants.TABLE));
          Map<String, String> state =
              PropertyDAO.toMap(
                  PropertyRepository.findProperties(session, dao.getId(), ICEBERG_VIEW));
          TableInfo info =
              dao.toTableInfo(
                      true,
                      catalog,
                      schema,
                      viewCreationContext(TableType.VIEW, schema, properties, state))
                  .properties(properties);
          return info;
        },
        "Failed to load view " + name,
        /* readOnly= */ true,
        // H2 REPEATABLE_READ does not snapshot property rows before their first query.
        Optional.of(TRANSACTION_SERIALIZABLE));
  }

  /** Loads an authorized view; native version allocation is serialized on its existing row. */
  public ViewMetadata loadIcebergViewMetadata(
      String catalog, String schema, String name, UUID expectedId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          TableInfoDAO found = findTableOrThrow(session, catalog, schema, name);
          if (!found.getId().equals(expectedId)) {
            throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
          }
          // Lock the parent before the view, matching name-changing operations.
          SchemaInfoDAO parent =
              RepositoryUtils.unavailableOnLockFailure(
                  "schema " + schema,
                  () -> {
                    SchemaInfoDAO locked =
                        session
                            .createSelectionQuery(
                                "from SchemaInfoDAO where id = :id and name = :name",
                                SchemaInfoDAO.class)
                            .setParameter("id", found.getSchemaId())
                            .setParameter("name", schema)
                            .setHibernateLockMode(LockMode.PESSIMISTIC_READ)
                            .getSingleResultOrNull();
                    if (locked != null) {
                      session.refresh(locked, LockMode.PESSIMISTIC_READ);
                    }
                    return locked;
                  });
          if (parent == null) {
            throw new BaseException(ErrorCode.SCHEMA_NOT_FOUND, "Schema not found: " + schema);
          }
          TableInfoDAO dao =
              RepositoryUtils.lockByKey(
                  session,
                  TableInfoDAO.class,
                  expectedId,
                  Map.of("name", name, "schemaId", parent.getId()),
                  "view " + name,
                  () ->
                      new BaseException(ErrorCode.TABLE_NOT_FOUND, "View does not exist: " + name));
          if (!TableType.VIEW.getValue().equals(dao.getType())) {
            throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "View does not exist: " + name);
          }
          TableInfo info = tableWithProperties(session, dao, catalog, parent.getName());
          var rows = PropertyRepository.findProperties(session, expectedId, ICEBERG_VIEW);
          Map<String, String> state = new HashMap<>(PropertyDAO.toMap(rows));
          boolean irc = "irc".equals(state.get("origin"));
          if (!irc) {
            updateNativeProjectionState(session, expectedId, info, rows, state);
          }
          return icebergViewMetadata(info, irc, state);
        },
        "Failed to load view " + name,
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  private static ViewMetadata icebergViewMetadata(
      TableInfo info, boolean irc, Map<String, String> state) {
    try {
      return ViewMetadataService.from(info, irc, state);
    } catch (BadRequestException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, e.getMessage(), e);
    }
  }

  private void updateNativeProjectionState(
      Session session, UUID id, TableInfo info, List<PropertyDAO> rows, Map<String, String> state) {
    var required =
        List.of(
            ViewMetadataService.NATIVE_SIGNATURE,
            ViewMetadataService.NATIVE_VERSION,
            ViewMetadataService.NATIVE_TIMESTAMP);
    if (required.stream().anyMatch(state::containsKey) && !state.keySet().containsAll(required)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Private view version state is incomplete; recreate the view");
    }
    var projected = icebergViewMetadata(info, false, Map.of());
    String signature = ViewMetadataService.nativeProjectionFingerprint(projected);
    if (signature.equals(state.get(ViewMetadataService.NATIVE_SIGNATURE))) {
      return;
    }
    int version = projected.currentVersionId();
    long timestamp = info.getCreatedAt();
    if (state.containsKey(ViewMetadataService.NATIVE_VERSION)) {
      try {
        int previous = Integer.parseInt(state.get(ViewMetadataService.NATIVE_VERSION));
        if (previous < 1) throw new ArithmeticException();
        version = Math.addExact(previous, 1);
      } catch (NumberFormatException | ArithmeticException e) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT, "Cannot advance private view version; recreate the view");
      }
      timestamp = System.currentTimeMillis();
    }
    state.put(ViewMetadataService.NATIVE_SIGNATURE, signature);
    state.put(ViewMetadataService.NATIVE_VERSION, Integer.toString(version));
    state.put(ViewMetadataService.NATIVE_TIMESTAMP, Long.toString(timestamp));
    rows.forEach(session::remove);
    session.flush();
    PropertyDAO.from(state, id, ICEBERG_VIEW).forEach(session::persist);
  }

  private static void requireIcebergView(Session session, TableInfoDAO dao, String name) {
    if (!TableType.VIEW.getValue().equals(dao.getType())) {
      throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "View does not exist: " + name);
    }
    if (!isIcebergView(session, dao.getId())) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Drop the UC-created view " + name + " through the UC Tables API");
    }
  }

  /** Checks the authorized view ID on the locked row before deleting it or its children. */
  public TableInfoDAO deleteViewForIceberg(
      String catalog, String schema, String name, UUID expectedViewId) {
    return deleteTable(
        catalog,
        schema,
        name,
        (session, dao) -> {
          if (!dao.getId().equals(expectedViewId)) {
            throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
          }
          requireIcebergView(session, dao, name);
        },
        /* shouldCleanUpStorageAndCommits= */ true);
  }

  /**
   * Create a table and return the UC Delta API {@link DeltaLoadTableResponse} in a single
   * transaction. The DAO persisted during create is the same one used to build the response, so
   * there's no second lookup or risk of a reader observing an intermediate state.
   *
   * <p>If {@code uniformFields} is non-empty the table is registered as UniForm-enabled: the
   * already-validated, already-normalized Iceberg fields (computed once in {@code
   * DeltaCreateTableMapper.toCreateTable}) are written onto the DAO before {@code session.persist},
   * so the create lands as a single INSERT carrying the uniform fields and the metadata-location is
   * normalized exactly once on this code path.
   */
  public DeltaLoadTableResponse createTableForDelta(
      CreateTable createTable, Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields) {
    requireNonIcebergFormat(createTable, "createTableForDelta");
    return createTableImpl(
        createTable,
        uniformFields,
        Optional.empty(),
        (session, dao, tableInfo) ->
            buildLoadTableResponse(
                session,
                dao,
                Optional.empty(),
                createTable.getCatalogName(),
                createTable.getSchemaName(),
                createTable.getName()));
  }

  private static void requireNonIcebergFormat(CreateTable createTable, String caller) {
    if (createTable.getDataSourceFormat() == DataSourceFormat.ICEBERG) {
      throw new BaseException(
          ErrorCode.UNSUPPORTED_TABLE_FORMAT,
          caller
              + " cannot create native ICEBERG tables; use the Iceberg REST catalog endpoints"
              + " instead.");
    }
  }

  /**
   * Shared implementation for the table {@code create} entry points. Validates the name, opens a
   * write transaction, builds the new {@link TableInfoDAO} (row, columns, properties), applies
   * UniForm or native Iceberg metadata when supplied, persists the DAO, then hands it and the built
   * {@link TableInfo} to {@code mapper} which picks the return shape each caller needs. Keeps the
   * create path as a single operation, and pins all DAO setters before {@code session.persist} so
   * the create lands as a single INSERT.
   */
  private <T> T createTableImpl(
      CreateTable createTable,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields,
      Optional<NormalizedURL> nativeIcebergMetadataLocation,
      CreateResultMapper<T> mapper) {
    T result = persistTable(createTable, uniformFields, nativeIcebergMetadataLocation, mapper);
    tableMetrics.recordTableCreated();
    return result;
  }

  private <T> T persistTable(
      CreateTable createTable,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields,
      Optional<NormalizedURL> nativeIcebergMetadataLocation,
      CreateResultMapper<T> mapper) {
    ValidationUtils.validateSqlObjectName(createTable.getName());
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    DataSourceFormat format = createTable.getDataSourceFormat();
    // `columns` arrives as null (not an empty list) when a client omits the field entirely, so
    // normalize before validating. Whether an empty column list is acceptable is a per-table-type
    // rule decided in the create branches below, and those checks must be the ones that reject the
    // request so the caller gets INVALID_ARGUMENT instead of an NPE here.
    List<ColumnInfo> columnInfos = Optional.ofNullable(createTable.getColumns()).orElse(List.of());
    columnInfos.forEach(c -> ColumnUtils.validateTypeJson(c, format));
    Long createTime = System.currentTimeMillis();
    String fullName = getTableFullName(createTable);
    LOGGER.debug("Creating table: {}", fullName);

    String catalogName = createTable.getCatalogName();
    String schemaName = createTable.getSchemaName();
    return writeTableName(
        catalogName,
        schemaName,
        "Error creating table: " + fullName,
        (session, schemaId) -> {
          // Check if table already exists
          TableInfoDAO existingTable =
              findBySchemaIdAndName(session, schemaId, createTable.getName());
          if (existingTable != null) {
            throw new BaseException(
                ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + fullName);
          }
          TableType tableType = Objects.requireNonNull(createTable.getTableType());
          // A managed table keeps its staging ID. Other tables and views receive a new UUID.
          UUID tableUUID;
          NormalizedURL storageLocation;
          if (tableType == TableType.EXTERNAL) {
            storageLocation = NormalizedURL.from(createTable.getStorageLocation());
            ValidationUtils.checkArgument(
                !storageLocation.isCloudStorageRoot(),
                "External table storage location must include a non-empty path prefix: %s",
                createTable.getStorageLocation());
            ExternalLocationUtils.validateNotOverlapWithManagedStorage(session, storageLocation);
            tableUUID = UUID.randomUUID();
          } else if (tableType == TableType.MANAGED) {
            storageLocation = NormalizedURL.from(createTable.getStorageLocation());
            serverProperties.checkManagedTableEnabled();
            if (createTable.getDataSourceFormat() != DataSourceFormat.DELTA
                && createTable.getDataSourceFormat() != DataSourceFormat.ICEBERG) {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "Managed table creation is only supported for Delta and Iceberg formats.");
            }
            // Find and commit the staging table with the same staging location. This single
            // transaction validates ownership and prevents a staging location from being reused.
            StagingTableDAO stagingTableDAO =
                repositories
                    .getStagingTableRepository()
                    .commitStagingTable(session, callerId, storageLocation);
            tableUUID = stagingTableDAO.getId();
            if (createTable.getDataSourceFormat() == DataSourceFormat.DELTA) {
              // MANAGED tables (created via either UC REST or Delta REST) must carry UC_TABLE_ID
              // in their properties, matching the staging UUID. UC has the staging UUID as the
              // source of truth; a request with a missing or mismatched UC_TABLE_ID gets rejected
              // here instead of producing an internally-inconsistent UC table that subsequent
              // commits would fail on.
              UcManagedDeltaContract.validateTableIdProperty(
                  createTable.getProperties(), tableUUID.toString());
            }
          } else if (tableType == TableType.METRIC_VIEW) {
            storageLocation = null;
            validateMetricView(session, createTable);
            tableUUID = UUID.randomUUID();
          } else if (tableType == TableType.VIEW) {
            storageLocation = null;
            validateView(session, createTable);
            tableUUID = UUID.randomUUID();
          } else if (tableType == TableType.STREAMING_TABLE) {
            throw new BaseException(
                ErrorCode.INVALID_ARGUMENT, "STREAMING TABLE creation is not supported yet.");
          } else if (tableType == TableType.MATERIALIZED_VIEW) {
            throw new BaseException(
                ErrorCode.INVALID_ARGUMENT, "MATERIALIZED VIEW creation is not supported yet.");
          } else {
            throw new BaseException(
                ErrorCode.INVALID_ARGUMENT,
                "Unrecognized table type " + createTable.getTableType());
          }
          TableInfo tableInfo =
              new TableInfo(
                      tableType == TableType.VIEW
                          ? nativeViewContext(
                              createTable.getProperties(), createTable.getSchemaName())
                          : null)
                  .name(createTable.getName())
                  .catalogName(createTable.getCatalogName())
                  .schemaName(createTable.getSchemaName())
                  .tableType(createTable.getTableType())
                  .dataSourceFormat(createTable.getDataSourceFormat())
                  .columns(columnInfos)
                  .comment(createTable.getComment())
                  .properties(createTable.getProperties())
                  .owner(callerId)
                  .createdAt(createTime)
                  .createdBy(callerId)
                  .updatedAt(createTime)
                  .updatedBy(callerId)
                  .storageLocation(storageLocation != null ? storageLocation.toString() : null)
                  .viewDefinition(createTable.getViewDefinition())
                  .tableId(tableUUID.toString());

          TableInfoDAO tableInfoDAO = TableInfoDAO.from(tableInfo, schemaId);
          // create columns
          tableInfoDAO
              .getColumns()
              .forEach(
                  c -> {
                    c.setId(UUID.randomUUID());
                    c.setTable(tableInfoDAO);
                  });
          // create properties
          PropertyDAO.from(tableInfo.getProperties(), tableInfoDAO.getId(), Constants.TABLE)
              .forEach(session::persist);
          // UniForm Iceberg fields (when supplied by the Delta create path) are written while the
          // entity is still transient so they're folded into the single INSERT below.
          DeltaUniformUtils.applyToDao(tableInfoDAO, uniformFields);
          nativeIcebergMetadataLocation.ifPresent(
              location -> tableInfoDAO.setIcebergMetadataLocation(location.toString()));
          session.persist(tableInfoDAO);
          if (tableType != TableType.MANAGED) {
            // Managed tables retain the owner grant saved when their staging table was created.
            repositories
                .getOwnershipRepository()
                .initializeOwner(session, tableUUID, callerId, schemaId);
          }
          if (RepositoryUtils.isViewLike(tableType.getValue())) {
            DependencyDAO.DependentType dependentType = DependencyDAO.DependentType.TABLE;
            // view_dependencies is optional (see validateViewLike); treat an absent list as empty.
            List<DependencyDAO> depDAOs =
                Optional.ofNullable(createTable.getViewDependencies())
                    .map(DependencyList::getDependencies)
                    .orElse(List.of())
                    .stream()
                    .map(dep -> DependencyDAO.from(dep, tableUUID, dependentType))
                    .toList();
            repositories
                .getDependencyRepository()
                .createDependencies(session, tableUUID, dependentType, depDAOs);
            tableInfo.setViewDependencies(
                new DependencyList().dependencies(DependencyDAO.toDependencyList(depDAOs)));
          }
          return mapper.apply(session, tableInfoDAO, tableInfo);
        });
  }

  /** Coordinate name claims through every catalog API when Iceberg view creation is enabled. */
  private <T> T writeTableName(
      String catalog, String schema, String errorMessage, BiFunction<Session, UUID, T> operation) {
    boolean lockSchema = serverProperties.isIcebergViewEnabled();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories.getSchemaRepository().getSchemaIdOrThrow(session, catalog, schema);
          if (lockSchema) {
            // A name that doesn't exist has no row to lock. Lock its parent before the lookup;
            // READ COMMITTED lets a waiting writer see names committed by the preceding writer.
            RepositoryUtils.lockByKey(
                session,
                SchemaInfoDAO.class,
                schemaId,
                Map.of("name", schema),
                "schema " + schema,
                () ->
                    new BaseException(
                        ErrorCode.SCHEMA_NOT_FOUND, "Schema not found: " + catalog + "." + schema));
          }
          return operation.apply(session, schemaId);
        },
        errorMessage,
        /* readOnly= */ false,
        lockSchema ? Optional.of(TRANSACTION_READ_COMMITTED) : Optional.empty());
  }

  @FunctionalInterface
  private interface CreateResultMapper<T> {
    T apply(Session session, TableInfoDAO dao, TableInfo tableInfo);
  }

  private void validateMetricView(Session session, CreateTable createTable) {
    validateViewLike(session, createTable, "metric view");
    // A metric view's dependencies are always client-supplied; require at least one.
    if (Optional.ofNullable(createTable.getViewDependencies())
        .map(DependencyList::getDependencies)
        .orElse(List.of())
        .isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "view_dependencies must contain at least one entry for metric view");
    }
  }

  private void validateView(Session session, CreateTable createTable) {
    validateViewLike(session, createTable, "view");
  }

  private void validateViewLike(Session session, CreateTable createTable, String entityLabel) {
    if (createTable.getViewDefinition() == null || createTable.getViewDefinition().isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "view_definition is required for " + entityLabel);
    }
    // A view (plain or metric) exposes its output as columns, and a reader resolves queries against
    // that column list, so a view with no columns is accepted by the server but unusable by any
    // engine. Reject it rather than persisting an unreadable entity. Column-level validation beyond
    // this (that each column matches the view definition) needs the definition semantics and stays
    // with the engine that owns them. Checked ahead of the dependency-existence lookups below so
    // this request-shape rule is reported without first spending those on an unusable request.
    if (Optional.ofNullable(createTable.getColumns()).orElse(List.of()).isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "columns must contain at least one entry for " + entityLabel);
    }
    // view_dependencies is optional here (shared by view + metric view):
    //  - a plain view may omit it (e.g. the Spark connector sends null when it cannot derive
    //    lineage from the view text).
    //  - metric views DO require it, enforced by the validateMetricView caller, not here.
    // When present, every listed dependency must resolve to an existing table/function.
    DependencyList viewDeps = createTable.getViewDependencies();
    if (viewDeps == null || viewDeps.getDependencies() == null) {
      return;
    }
    List<DependencyDAO> depDAOs =
        viewDeps.getDependencies().stream()
            .map(dep -> DependencyDAO.from(dep, null, DependencyDAO.DependentType.TABLE))
            .collect(Collectors.toList());
    validateDependenciesExist(session, depDAOs);
  }

  private void validateDependenciesExist(Session session, List<DependencyDAO> depDAOs) {
    for (DependencyDAO dep : depDAOs) {
      String fullName =
          dep.getDependencyCatalog()
              + "."
              + dep.getDependencySchema()
              + "."
              + dep.getDependencyName();
      UUID schemaId =
          repositories
              .getSchemaRepository()
              .getSchemaIdOrThrow(session, dep.getDependencyCatalog(), dep.getDependencySchema());
      switch (dep.getDependencyType()) {
        case TABLE:
          if (findBySchemaIdAndName(session, schemaId, dep.getDependencyName()) == null) {
            throw new BaseException(
                ErrorCode.NOT_FOUND, "View dependency table does not exist: " + fullName);
          }
          break;
        case FUNCTION:
          if (repositories
                  .getFunctionRepository()
                  .getFunctionDAO(session, schemaId, dep.getDependencyName())
              == null) {
            throw new BaseException(
                ErrorCode.NOT_FOUND, "View dependency function does not exist: " + fullName);
          }
          break;
        default:
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT,
              "View dependency type " + dep.getDependencyType() + " not supported: " + fullName);
      }
    }
  }

  public TableInfoDAO findBySchemaIdAndName(Session session, UUID schemaId, String name) {
    String hql = "FROM TableInfoDAO t WHERE t.schemaId = :schemaId AND t.name = :name";
    Query<TableInfoDAO> query = session.createQuery(hql, TableInfoDAO.class);
    query.setParameter("schemaId", schemaId);
    query.setParameter("name", name);
    LOGGER.debug("Finding table by schemaId: {} and name: {}", schemaId, name);
    return query.uniqueResult(); // Returns null if no result is found
  }

  private String getTableFullName(CreateTable createTable) {
    return createTable.getCatalogName()
        + "."
        + createTable.getSchemaName()
        + "."
        + createTable.getName();
  }

  /**
   * Return the list of tables in ascending order of table name.
   *
   * @param catalogName
   * @param schemaName
   * @param maxResults
   * @param pageToken
   * @param omitProperties
   * @param omitColumns
   * @return
   */
  public ListTablesResponse listTables(
      String catalogName,
      String schemaName,
      Optional<Integer> maxResults,
      Optional<String> pageToken,
      Boolean omitProperties,
      Boolean omitColumns) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories
                  .getSchemaRepository()
                  .getSchemaIdOrThrow(session, catalogName, schemaName);
          return listTables(
              session,
              schemaId,
              catalogName,
              schemaName,
              maxResults,
              pageToken,
              omitProperties,
              omitColumns);
        },
        "Failed to list tables",
        /* readOnly= */ true);
  }

  /**
   * One page of the tables in a schema that carry an Iceberg metadata pointer, and the token for
   * the page after it. An empty {@code nextPageToken} means the listing is complete. The raw DAOs
   * are returned (rather than converted {@code TableInfo}s) so a caller can authorize the listing
   * per table by id and read each name without materializing an API model; callers must read only
   * eager fields ({@code id}, {@code name}), since the rows are detached once the page returns.
   */
  public record IcebergTablePage(List<TableInfoDAO> tableDaos, Optional<String> nextPageToken) {}

  /**
   * Lists the tables in a schema that carry an Iceberg metadata pointer -- a Delta UniForm
   * projection or a native Iceberg table.
   *
   * <p>Whether a table carries one is decided in the query, so a page of rows is a page of names
   * and the token resumes after a name the caller was given. It is also read from the very row the
   * page was read from, so a table created or dropped after this page was read cannot affect it:
   * callers that resolved each listed name a second time to answer the same question would instead
   * fail the whole listing when a table was dropped in between.
   *
   * @param pageToken the token from the previous page, or empty to start at the first table
   * @param maxResults how many names to answer with at most; empty answers with one page of them,
   *     which is what a caller following the token to the end of the schema wants
   */
  public IcebergTablePage listIcebergTables(
      String catalogName,
      String schemaName,
      Optional<String> pageToken,
      Optional<Integer> maxResults) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories
                  .getSchemaRepository()
                  .getSchemaIdOrThrow(session, catalogName, schemaName);
          List<TableInfoDAO> rows =
              LISTING_HELPER.listEntity(
                  session,
                  maxResults,
                  pageToken,
                  schemaId,
                  Optional.of(root -> root.get("icebergMetadataLocation").isNotNull()));
          return new IcebergTablePage(
              rows, Optional.ofNullable(LISTING_HELPER.getNextPageToken(rows, maxResults)));
        },
        "Failed to list tables",
        /* readOnly= */ true);
  }

  public ListTablesResponse listTables(
      Session session,
      UUID schemaId,
      String catalogName,
      String schemaName,
      Optional<Integer> maxResults,
      Optional<String> pageToken,
      Boolean omitProperties,
      Boolean omitColumns) {
    List<TableInfoDAO> tableInfoDAOList =
        LISTING_HELPER.listEntity(session, maxResults, pageToken, schemaId);
    String nextPageToken = LISTING_HELPER.getNextPageToken(tableInfoDAOList, maxResults);
    // Load properties and view dependencies for the whole page up front rather than per table, so
    // a page costs a constant number of queries instead of one or two per table.
    Map<UUID, List<PropertyDAO>> propertiesByTableId =
        PropertyRepository.findPropertiesByEntityIds(
            session,
            tableInfoDAOList.stream()
                .filter(dao -> !omitProperties || TableType.VIEW.getValue().equals(dao.getType()))
                .map(TableInfoDAO::getId)
                .toList(),
            Constants.TABLE);
    Map<UUID, List<PropertyDAO>> icebergStateByViewId =
        PropertyRepository.findPropertiesByEntityIds(
            session,
            tableInfoDAOList.stream()
                .filter(dao -> TableType.VIEW.getValue().equals(dao.getType()))
                .map(TableInfoDAO::getId)
                .toList(),
            ICEBERG_VIEW);
    Map<UUID, List<DependencyDAO>> dependenciesByViewId =
        repositories
            .getDependencyRepository()
            .getDependenciesByDependentIds(
                session,
                tableInfoDAOList.stream()
                    .filter(dao -> RepositoryUtils.isViewLike(dao.getType()))
                    .map(TableInfoDAO::getId)
                    .toList(),
                DependencyDAO.DependentType.TABLE);
    List<TableInfo> result = new ArrayList<>();
    for (TableInfoDAO tableInfoDAO : tableInfoDAOList) {
      Map<String, String> properties =
          PropertyDAO.toMap(propertiesByTableId.getOrDefault(tableInfoDAO.getId(), List.of()));
      TableInfo tableInfo =
          tableInfoDAO.toTableInfo(
              !omitColumns,
              catalogName,
              schemaName,
              viewCreationContext(
                  TableType.valueOf(tableInfoDAO.getType()),
                  schemaName,
                  properties,
                  PropertyDAO.toMap(
                      icebergStateByViewId.getOrDefault(tableInfoDAO.getId(), List.of()))));
      if (!omitProperties && propertiesByTableId.containsKey(tableInfoDAO.getId())) {
        tableInfo.setProperties(properties);
      }
      if (RepositoryUtils.isViewLike(tableInfoDAO.getType())) {
        List<DependencyDAO> dependencies =
            dependenciesByViewId.getOrDefault(tableInfoDAO.getId(), List.of());
        tableInfo.setViewDependencies(
            new DependencyList().dependencies(DependencyDAO.toDependencyList(dependencies)));
      }
      result.add(tableInfo);
    }
    return new ListTablesResponse().tables(result).nextPageToken(nextPageToken);
  }

  /** Transfers ownership, validating view recipients against the locked table. */
  public TableInfo updateTable(
      String fullName,
      UpdateTable updateTable,
      boolean canTransferViewToRecipient,
      Runnable beforeCommit) {
    String[] parts = ValidationUtils.splitFullName(fullName, 3, "Invalid table name: " + fullName);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories.getSchemaRepository().getSchemaIdOrThrow(session, parts[0], parts[1]);
          TableInfoDAO dao = findBySchemaIdAndName(session, schemaId, parts[2]);
          if (dao == null) {
            throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + fullName);
          }
          String owner =
              repositories
                  .getOwnershipRepository()
                  .updateOwner(session, dao, updateTable.getOwner(), beforeCommit);
          if (RepositoryUtils.isViewLike(dao.getType()) && !canTransferViewToRecipient) {
            throw new BaseException(
                ErrorCode.PERMISSION_DENIED,
                "Only a metastore admin can transfer a view, function, or model to another user.");
          }
          dao.setOwner(owner);
          dao.setUpdatedAt(new Date());
          dao.setUpdatedBy(IdentityUtils.findPrincipalEmailAddress());
          TableInfo result = tableWithProperties(session, dao, parts[0], parts[1]);
          RepositoryUtils.attachDependencies(
              result, dao, session, repositories.getDependencyRepository());
          return result;
        },
        "Failed to update table owner",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  /**
   * Variant of {@link #deleteTable(String, String, String)} taking the table's three-part name as a
   * single dotted string.
   */
  public TableInfoDAO deleteTable(String fullName) {
    String[] parts = ValidationUtils.splitFullName(fullName, 3, "Invalid table name: " + fullName);
    return deleteTable(parts[0], parts[1], parts[2]);
  }

  /**
   * Deletes a table and returns the deleted table's DAO. The DAO is detached; do not access its
   * lazy fields.
   */
  public TableInfoDAO deleteTable(String catalog, String schema, String table) {
    return deleteTable(
        catalog, schema, table, (session, dao) -> {}, /* shouldCleanUpStorageAndCommits= */ true);
  }

  /**
   * Variant of {@link #deleteTable(String, String, String)} for the UC Delta API: rejects a
   * non-Delta table in the same transaction that deletes it.
   */
  public TableInfoDAO deleteTableForDelta(String catalog, String schema, String table) {
    return deleteTable(
        catalog,
        schema,
        table,
        (session, dao) -> requireDeltaTable(dao, catalog, schema, table),
        /* shouldCleanUpStorageAndCommits= */ true);
  }

  /**
   * Removes a managed Iceberg table's registration without scheduling storage cleanup. Checks the
   * previously read table identity and metadata pointer under the commit lock, so the caller's
   * metadata is still final when the registration is removed.
   *
   * @param catalog the catalog name
   * @param schema the schema name
   * @param table the table name
   * @param expectedTableId the table UUID used to read the metadata
   * @param expectedMetadataLocation the stored metadata pointer used for that read
   * @return the deleted table's detached DAO; do not access its lazy fields
   * @throws BaseException with INVALID_ARGUMENT for other table types, or TABLE_NOT_FOUND if absent
   * @throws BaseException with UNAVAILABLE if the table changed; retry after reading its metadata
   */
  public TableInfoDAO unregisterManagedIcebergTable(
      String catalog,
      String schema,
      String table,
      UUID expectedTableId,
      String expectedMetadataLocation) {
    return deleteTable(
        catalog,
        schema,
        table,
        (session, dao) -> {
          requireManagedIcebergTable(dao, catalog, schema, table);
          if (!dao.getId().equals(expectedTableId)
              || !dao.getIcebergMetadataLocation().equals(expectedMetadataLocation)) {
            throw new BaseException(
                ErrorCode.UNAVAILABLE,
                "Table changed while reading metadata: "
                    + catalog
                    + "."
                    + schema
                    + "."
                    + table
                    + "; retry unregister.");
          }
        },
        /* shouldCleanUpStorageAndCommits= */ false);
  }

  private static void requireManagedIcebergTable(
      TableInfoDAO dao, String catalog, String schema, String table) {
    if (!TableType.MANAGED.getValue().equals(dao.getType())
        || !DataSourceFormat.ICEBERG.getValue().equals(dao.getDataSourceFormat())) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Only managed Iceberg tables can be unregistered: "
              + catalog
              + "."
              + schema
              + "."
              + table);
    }
    if (dao.getIcebergMetadataLocation() == null) {
      throw tableNotFound(table);
    }
  }

  private TableInfoDAO deleteTable(
      String catalog,
      String schema,
      String table,
      BiConsumer<Session, TableInfoDAO> check,
      boolean shouldCleanUpStorageAndCommits) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories.getSchemaRepository().getSchemaIdOrThrow(session, catalog, schema);
          return deleteTable(session, schemaId, table, check, shouldCleanUpStorageAndCommits);
        },
        "Failed to delete table",
        /* readOnly= */ false);
  }

  TableInfoDAO deleteTable(Session session, UUID schemaId, String tableName) {
    return deleteTable(
        session,
        schemaId,
        tableName,
        (connection, dao) -> {},
        /* shouldCleanUpStorageAndCommits= */ true);
  }

  private TableInfoDAO deleteTable(
      Session session,
      UUID schemaId,
      String tableName,
      BiConsumer<Session, TableInfoDAO> check,
      boolean shouldCleanUpStorageAndCommits) {
    TableInfoDAO found = findBySchemaIdAndName(session, schemaId, tableName);
    if (found == null) {
      throw tableNotFound(tableName);
    }
    Map<String, Object> key = Map.of("name", tableName);
    // A commit rewrites the table's columns under this lock; waiting for it lets the column delete
    // below see the rows the commit wrote.
    TableInfoDAO tableInfoDAO =
        RepositoryUtils.lockByKey(
            session,
            TableInfoDAO.class,
            found.getId(),
            key,
            "table " + tableName,
            () -> tableNotFound(tableName));
    check.accept(session, tableInfoDAO);
    if (shouldCleanUpStorageAndCommits
        && TableType.MANAGED.getValue().equals(tableInfoDAO.getType())) {
      repositories
          .getStorageCleanupTaskRepository()
          .create(
              session,
              ManagedResourceType.TABLE,
              tableInfoDAO.getId(),
              tableInfoDAO.getName(),
              tableInfoDAO.getUrl());
      repositories
          .getDeltaCommitRepository()
          .permanentlyDeleteTableCommits(session, tableInfoDAO.getId());
    }
    if (RepositoryUtils.isViewLike(tableInfoDAO.getType())) {
      repositories
          .getDependencyRepository()
          .deleteDependencies(session, tableInfoDAO.getId(), DependencyDAO.DependentType.TABLE);
    }
    PropertyRepository.findProperties(session, tableInfoDAO.getId(), Constants.TABLE)
        .forEach(session::remove);
    if (TableType.VIEW.getValue().equals(tableInfoDAO.getType())) {
      PropertyRepository.findProperties(session, tableInfoDAO.getId(), ICEBERG_VIEW)
          .forEach(session::remove);
    }
    // Delete the columns with one statement, not through the session's cascade. A commit can
    // replace the column rows while this drop waits for the lock; a DELETE reads the latest rows,
    // while the cascade first loads the columns with a plain read, which on MySQL REPEATABLE READ
    // returns the snapshot from before the wait and fails the drop on rows already gone.
    session
        .createMutationQuery("delete from ColumnInfoDAO where table.id = :id")
        .setParameter("id", tableInfoDAO.getId())
        .executeUpdate();
    RepositoryUtils.deleteByKey(session, tableInfoDAO, key, () -> tableNotFound(tableName));
    return tableInfoDAO;
  }

  private static BaseException tableNotFound(String tableName) {
    return new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + tableName);
  }

  /**
   * Renames a table within the same schema. Looks up the source table by its three-part name
   * (throwing {@link ErrorCode#TABLE_NOT_FOUND} if absent) and rejects a collision with an existing
   * table of the target name in the same schema (throwing {@link ErrorCode#TABLE_ALREADY_EXISTS}).
   * Renaming a table to its current name is an idempotent no-op. Metadata-only: the table UUID,
   * schema, and storage location are all unchanged.
   */
  public void renameTable(String catalog, String schema, String table, String newName) {
    renameTable(catalog, schema, table, newName, dao -> {});
  }

  /**
   * Variant of {@link #renameTable(String, String, String, String)} for the UC Delta API: rejects a
   * non-Delta table in the same transaction that renames it, before the no-op and conflict checks.
   */
  public void renameTableForDelta(String catalog, String schema, String table, String newName) {
    renameTable(
        catalog, schema, table, newName, dao -> requireDeltaTable(dao, catalog, schema, table));
  }

  private void renameTable(
      String catalog, String schema, String table, String newName, Consumer<TableInfoDAO> check) {
    ValidationUtils.validateSqlObjectName(newName);
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    writeTableName(
        catalog,
        schema,
        "Failed to rename table " + catalog + "." + schema + "." + table,
        (session, schemaId) -> {
          TableInfoDAO tableInfoDAO = findBySchemaIdAndName(session, schemaId, table);
          if (tableInfoDAO == null) {
            throw new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + table);
          }
          check.accept(tableInfoDAO);
          // Do the no-op check after the table lookup. A missing table must still return
          // TABLE_NOT_FOUND rather than succeed as a no-op.
          if (table.equals(newName)) {
            return null;
          }
          if (findBySchemaIdAndName(session, schemaId, newName) != null) {
            throw new BaseException(
                ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + newName);
          }
          tableInfoDAO.setName(newName);
          tableInfoDAO.setUpdatedAt(new Date());
          tableInfoDAO.setUpdatedBy(callerId);
          session.merge(tableInfoDAO);
          return null;
        });
  }
}
