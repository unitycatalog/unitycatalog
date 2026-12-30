package io.unitycatalog.server.persist;

import static java.sql.Connection.TRANSACTION_READ_COMMITTED;
import static java.sql.Connection.TRANSACTION_REPEATABLE_READ;

import io.unitycatalog.server.auth.TableHierarchy;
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
import io.unitycatalog.server.observability.TableMetrics;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.DeltaCommitDAO;
import io.unitycatalog.server.persist.dao.DependencyDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.RegistrationStorage;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.service.delta.DeltaUniformUtils;
import io.unitycatalog.server.service.delta.DeltaUpdateTableMapper;
import io.unitycatalog.server.service.delta.UcManagedDeltaContract;
import io.unitycatalog.server.utils.ColumnUtils;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.tuple.Pair;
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
          Optional<StagingTableDAO> stagingTableDAO = findLiveStagingTable(session, tableId);
          if (stagingTableDAO.isPresent()) {
            // Staging rows always become MANAGED Delta on finalize, so project them as MANAGED.
            return new TableStorageLocationInfo(
                NormalizedURL.from(stagingTableDAO.get().getStagingLocation()), TableType.MANAGED);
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
   * Captures the table and parent IDs and stored names in a single database query.
   *
   * @param catalog the catalog name
   * @param schema the schema name
   * @param table the table name
   * @return the stored table and parent IDs and names, or empty if any component is absent
   */
  public Optional<TableHierarchy> findTableHierarchy(String catalog, String schema, String table) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            session
                .createQuery(
                    """
                    SELECT c.id, c.name, s.id, s.name, t.id, t.name
                    FROM TableInfoDAO t
                    JOIN SchemaInfoDAO s ON t.schemaId = s.id
                    JOIN CatalogInfoDAO c ON s.catalogId = c.id
                    WHERE c.name = :catalog AND s.name = :schema AND t.name = :table
                    """,
                    TableHierarchy.class)
                .setParameter("catalog", catalog)
                .setParameter("schema", schema)
                .setParameter("table", table)
                .uniqueResultOptional(),
        "Failed to find table hierarchy",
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
          return findLiveStagingTable(session, stagingTableId)
              .map(stagingTableDAO -> NormalizedURL.from(stagingTableDAO.getStagingLocation()))
              .orElseThrow(
                  () ->
                      new BaseException(
                          ErrorCode.TABLE_NOT_FOUND,
                          "Staging table not found with id: " + stagingTableId));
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
            schemaId =
                findLiveStagingTable(session, tableId)
                    .orElseThrow(
                        () ->
                            new BaseException(
                                ErrorCode.TABLE_NOT_FOUND,
                                "Neither table nor staging table found with id: " + tableId))
                    .getSchemaId();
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

  /**
   * Finds a staging table by ID. Once committed, a staging row shares its ID and location with the
   * table it became, so it is skipped after that table is dropped.
   */
  private static Optional<StagingTableDAO> findLiveStagingTable(Session session, UUID tableId) {
    return Optional.ofNullable(session.get(StagingTableDAO.class, tableId))
        .filter(
            stagingTableDAO ->
                !stagingTableDAO.isStageCommitted()
                    || session.get(TableInfoDAO.class, tableId) != null);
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
          TableInfo tableInfo = tableInfoDAO.toTableInfo(true, catalogName, schemaName);
          RepositoryUtils.attachProperties(
              tableInfo,
              TableInfo::setProperties,
              tableInfo.getTableId(),
              Constants.TABLE,
              session);
          RepositoryUtils.attachDependencies(
              tableInfo, tableInfoDAO, session, repositories.getDependencyRepository());
          return tableInfo;
        },
        "Failed to get table",
        /* readOnly= */ true,
        // One snapshot for the row, properties, and dependencies, which updateTable changes
        // together.
        Optional.of(TransactionManager.snapshotIsolation(sessionFactory)));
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
        /* readOnly= */ false,
        // As in DeltaCommitRepository.postCommit: reads after the table lock must see the commit
        // that held it, which MySQL's REPEATABLE READ snapshot would hide.
        Optional.of(TRANSACTION_READ_COMMITTED));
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

  /**
   * Checks an external table's name and location as creating the table checks them, without writing
   * anything. An Iceberg create calls this before it prepares the location, and a staged commit
   * before it writes the first metadata file, so neither leaves files at a location the create
   * rejects. The name is checked first and under the storage lock, so a repeated or concurrent
   * create of the same table reports the name conflict, not an overlap with itself.
   *
   * @throws BaseException with {@link ErrorCode#TABLE_ALREADY_EXISTS} if the name is taken, or
   *     {@link ErrorCode#INVALID_ARGUMENT} if a table can't be created at the location
   */
  public void validateExternalTableLocation(
      String catalogName,
      String schemaName,
      String tableName,
      NormalizedURL storageLocation,
      DataSourceFormat dataSourceFormat) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          ExternalLocationUtils.lockStorageAllocation(session);
          UUID schemaId =
              repositories
                  .getSchemaRepository()
                  .getSchemaIdOrThrow(session, catalogName, schemaName);
          if (findBySchemaIdAndName(session, schemaId, tableName) != null) {
            throw new BaseException(
                ErrorCode.TABLE_ALREADY_EXISTS,
                "Table already exists: " + schemaName + "." + tableName);
          }
          validateExternalTableLocation(
              session, storageLocation, storageLocation.toString(), dataSourceFormat);
          return null;
        },
        "Failed to validate external table location",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  /**
   * @param requestedLocation the location as the request spelled it, for the error message
   */
  private void validateExternalTableLocation(
      Session session,
      NormalizedURL storageLocation,
      String requestedLocation,
      DataSourceFormat dataSourceFormat) {
    ValidationUtils.checkArgument(
        !storageLocation.isCloudStorageRoot(),
        "External table storage location must include a non-empty path prefix: %s",
        requestedLocation);
    ExternalLocationUtils.validateExternalStorageAvailable(session, storageLocation);
    repositories
        .getStorageLocationValidator()
        .validateLocation(
            session,
            storageLocation,
            Constants.MAX_STORAGE_LOCATION_LENGTH,
            StorageLimits.Extent.ofTable(dataSourceFormat));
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

  /** Resolves an unused registration path to configured storage before any file is read. */
  public RegistrationStorage getIcebergRegistrationStorage(
      String catalog, String schema, NormalizedURL path) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> resolveRegistrationStorage(session, catalog, schema, path),
        "Failed to resolve Iceberg registration storage",
        /* readOnly= */ true);
  }

  /** Rechecks a captured boundary; a removed namespace or location requires a new attempt. */
  public void validateIcebergRegistrationStorage(
      String catalog, String schema, NormalizedURL path, RegistrationStorage expected) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          validateRegistrationStorage(session, catalog, schema, path, expected);
          return null;
        },
        "Failed to recheck Iceberg registration storage",
        /* readOnly= */ true);
  }

  private void validateRegistrationStorage(
      Session session,
      String catalog,
      String schema,
      NormalizedURL path,
      RegistrationStorage expected) {
    String message = "The registration storage boundary changed; retry the request.";
    try {
      requireRegistrationBinding(
          expected.equals(resolveRegistrationStorage(session, catalog, schema, path)), message);
    } catch (BaseException e) {
      if (e.getErrorCode() == ErrorCode.CATALOG_NOT_FOUND
          || e.getErrorCode() == ErrorCode.SCHEMA_NOT_FOUND
          || e.getErrorCode() == ErrorCode.PERMISSION_DENIED
          || e.getErrorCode() == ErrorCode.NOT_FOUND) {
        throw new BaseException(ErrorCode.UNAVAILABLE, message, e);
      }
      throw e;
    }
  }

  private RegistrationStorage resolveRegistrationStorage(
      Session session, String catalog, String schema, NormalizedURL path) {
    return ExternalLocationUtils.resolveRegistrationStorage(
        session,
        RepositoryUtils.getCatalogAndSchemaDaoOrThrow(session, catalog, schema),
        path,
        Optional.ofNullable(serverProperties.get(ServerProperties.Property.TABLE_STORAGE_ROOT))
            .map(NormalizedURL::from),
        Optional.ofNullable(serverProperties.get(ServerProperties.Property.MODEL_STORAGE_ROOT))
            .map(NormalizedURL::from));
  }

  /**
   * Loads the checked credential snapshot in a short transaction. Storage operations use the
   * detached snapshot after the connection is released; insertion checks the binding again.
   *
   * @param storage the boundary and identities captured before registration reads storage
   * @return the detached location and credential, or empty for local storage or per-bucket
   *     configuration
   * @throws BaseException if the captured external location or credential binding changed
   */
  public Optional<LocationCredential> getRegistrationLocationCredential(
      RegistrationStorage storage) {
    if (storage.credential().isEmpty()) {
      return Optional.empty();
    }
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          Optional<LocationCredential> credential = lockRegistrationCredential(session, storage);
          CooperativeDeadline.checkRequestCancelled();
          return credential;
        },
        "Failed to bind registration storage",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  private static void requireRegistrationBinding(boolean condition, String message) {
    if (!condition) {
      throw new BaseException(ErrorCode.UNAVAILABLE, message);
    }
  }

  private static Optional<LocationCredential> lockRegistrationCredential(
      Session session, RegistrationStorage storage) {
    return storage
        .credential()
        .map(
            expected -> {
              ExternalLocationDAO location =
                  RepositoryUtils.getForUpdate(
                      session, ExternalLocationDAO.class, expected.locationId());
              requireRegistrationBinding(
                  location != null
                      && expected.location().equals(NormalizedURL.from(location.getUrl()))
                      && expected.credentialId().equals(location.getCredentialId())
                      && Objects.equals(expected.endpoint(), location.getEndpoint())
                      && Objects.equals(
                          expected.pathStyleAccess(), location.getS3PathStyleAccess()),
                  "The registration storage credential changed; retry the request.");
              CredentialDAO credential =
                  RepositoryUtils.getForUpdate(
                      session, CredentialDAO.class, expected.credentialId());
              requireRegistrationBinding(
                  credential != null
                      && expected.fingerprint().equals(credential.getCredentialFingerprint()),
                  "The registration storage credential changed; retry the request.");
              return new LocationCredential(location, credential);
            });
  }

  private static UUID lockRegistrationNamespace(
      Session session, String catalogName, String schemaName, RegistrationStorage storage) {
    CatalogInfoDAO catalog =
        RepositoryUtils.getForUpdate(session, CatalogInfoDAO.class, storage.catalogId());
    SchemaInfoDAO schema =
        RepositoryUtils.getForUpdate(session, SchemaInfoDAO.class, storage.schemaId());
    requireRegistrationBinding(
        catalog != null
            && schema != null
            && catalogName.equals(catalog.getName())
            && schemaName.equals(schema.getName())
            && storage.catalogId().equals(schema.getCatalogId()),
        "The registration namespace changed; retry the request.");
    return schema.getId();
  }

  /**
   * Adopts existing Iceberg storage as a managed table. The transaction rechecks the authorized
   * boundary and path overlaps while holding the lock shared with table creation.
   */
  public TableInfo registerTableForIceberg(
      CreateTable createTable, NormalizedURL metadataLocation, RegistrationStorage storage) {
    ValidationUtils.checkArgument(
        createTable.getTableType() == TableType.MANAGED
            && createTable.getDataSourceFormat() == DataSourceFormat.ICEBERG,
        "Registration requires a managed Iceberg table.");
    return recordIfCreated(
        persistTable(
            createTable,
            Optional.empty(),
            Optional.of(metadataLocation),
            Optional.of(storage),
            (session, dao, tableInfo) -> tableInfo));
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
    return recordIfCreated(
        persistTable(
            createTable, uniformFields, nativeIcebergMetadataLocation, Optional.empty(), mapper));
  }

  private <T> T recordIfCreated(Persisted<T> persisted) {
    if (!persisted.isReplay()) {
      tableMetrics.recordTableCreated();
    }
    return persisted.result();
  }

  private <T> Persisted<T> persistTable(
      CreateTable createTable,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields,
      Optional<NormalizedURL> nativeIcebergMetadataLocation,
      Optional<RegistrationStorage> registrationStorage,
      CreateResultMapper<T> mapper) {
    ValidationUtils.validateSqlObjectName(createTable.getName());
    TableType tableType =
        ValidationUtils.checkNotNull(createTable.getTableType(), "table_type is required.");
    // The external and managed branches below both read the location.
    boolean needsLocation = tableType == TableType.EXTERNAL || tableType == TableType.MANAGED;
    ValidationUtils.checkArgument(
        !needsLocation || createTable.getStorageLocation() != null,
        "storage_location is required for table_type %s.",
        tableType);
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    DataSourceFormat format = createTable.getDataSourceFormat();
    // `columns` arrives as null (not an empty list) when a client omits the field entirely, so
    // normalize before validating. Whether an empty column list is acceptable is a per-table-type
    // rule decided in the create branches below, and those checks must be the ones that reject the
    // request so the caller gets INVALID_ARGUMENT instead of an NPE here.
    List<ColumnInfo> columnInfos = Optional.ofNullable(createTable.getColumns()).orElse(List.of());
    columnInfos.forEach(
        c -> {
          ColumnUtils.validateTypeJson(c, format);
          ColumnUtils.validateRequiredFields(c);
        });
    Long createTime = System.currentTimeMillis();
    String fullName = getTableFullName(createTable);
    LOGGER.debug("Creating table: {}", fullName);

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (createTable.getStorageLocation() != null) {
            ExternalLocationUtils.lockStorageAllocation(session);
          }
          if (registrationStorage.isPresent()) {
            CooperativeDeadline.checkRequestCancelled();
          }
          String catalogName = createTable.getCatalogName();
          String schemaName = createTable.getSchemaName();
          UUID schemaId =
              registrationStorage.isPresent()
                  ? lockRegistrationNamespace(
                      session, catalogName, schemaName, registrationStorage.get())
                  : repositories
                      .getSchemaRepository()
                      .lockSchemaIdOrThrow(session, catalogName, schemaName);

          // Check if table already exists
          TableInfoDAO existingTable =
              findBySchemaIdAndName(session, schemaId, createTable.getName());
          if (existingTable != null) {
            if (registrationStorage.isEmpty()
                && isCommittedStagedCreate(callerId, createTable, existingTable)) {
              // Commits and updates lock the table's row, so it stays as checked here until the
              // response is built.
              TableInfoDAO locked =
                  lockTable(
                      session,
                      schemaId,
                      createTable.getName(),
                      () ->
                          new BaseException(
                              ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + fullName));
              TableInfo current =
                  toTableInfoWithProperties(session, locked, catalogName, schemaName);
              if (isCommittedStagedCreate(callerId, createTable, locked)
                  && isUnchangedSinceCreate(session, current)
                  && isDescribedBy(current, locked, createTable, columnInfos, uniformFields)) {
                return new Persisted<>(
                    mapper.apply(session, locked, current), /* isReplay= */ true);
              }
            }
            throw new BaseException(
                ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + fullName);
          }
          // `tableUUID` is the table's primary key. The shape is uniform across the three
          // creatable branches (external, managed, metric view); the only divergence is the
          // source of the UUID (the staging id for staged creates, otherwise a new UUID).
          // The string form is generated exactly once below at `tableInfo.tableId(...)`.
          UUID tableUUID;
          NormalizedURL storageLocation;
          if (tableType == TableType.EXTERNAL) {
            storageLocation = NormalizedURL.from(createTable.getStorageLocation());
            validateExternalTableLocation(
                session,
                storageLocation,
                createTable.getStorageLocation(),
                createTable.getDataSourceFormat());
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
            if (registrationStorage.isPresent()) {
              lockRegistrationCredential(session, registrationStorage.get());
              registrationStorage
                  .get()
                  .externalLocationId()
                  .ifPresent(
                      id ->
                          requireRegistrationBinding(
                              RepositoryUtils.getForUpdate(session, ExternalLocationDAO.class, id)
                                  != null,
                              "The registration storage boundary changed; retry the request."));
              validateRegistrationStorage(
                  session, catalogName, schemaName, storageLocation, registrationStorage.get());
              tableUUID = UUID.randomUUID();
            } else {
              // Commit the caller's staging table in the same transaction to prevent reuse.
              StagingTableDAO stagingTableDAO =
                  repositories
                      .getStagingTableRepository()
                      .commitStagingTable(
                          session, callerId, storageLocation, schemaId, createTable.getName());
              tableUUID = stagingTableDAO.getId();
            }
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
              new TableInfo()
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
          registrationStorage.ifPresent(
              storage -> tableInfoDAO.setRegistrationStorageRoot(storage.location().toString()));
          if (registrationStorage.isPresent()) {
            CooperativeDeadline.checkRequestCancelled();
          }
          session.persist(tableInfoDAO);
          if (tableType != TableType.MANAGED || registrationStorage.isPresent()) {
            // Only staged managed creates already have a persisted owner grant.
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
          return new Persisted<>(
              mapper.apply(session, tableInfoDAO, tableInfo), /* isReplay= */ false);
        },
        "Error creating table: " + fullName,
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  @FunctionalInterface
  private interface CreateResultMapper<T> {
    T apply(Session session, TableInfoDAO dao, TableInfo tableInfo);
  }

  /** A create's result, and whether it repeated an earlier create instead of writing a table. */
  private record Persisted<T>(T result, boolean isReplay) {}

  /**
   * Whether a staged managed Delta create repeats the caller's own earlier create of {@code
   * existing}, as when a client resends a create whose response it never got. A managed Delta table
   * keeps the id and location it was staged with, so the request names that create when its
   * location and {@link TableProperties#UC_TABLE_ID} are the existing table's, and the caller
   * created the table and still owns it. Iceberg creates are left out: the Iceberg REST commit
   * writes a new metadata file before reaching this point.
   */
  private static boolean isCommittedStagedCreate(
      String callerId, CreateTable createTable, TableInfoDAO existing) {
    if (createTable.getTableType() != TableType.MANAGED
        || createTable.getDataSourceFormat() != DataSourceFormat.DELTA
        || createTable.getStorageLocation() == null
        || !TableType.MANAGED.toString().equals(existing.getType())
        || !DataSourceFormat.DELTA.toString().equals(existing.getDataSourceFormat())) {
      return false;
    }
    Map<String, String> properties =
        Optional.ofNullable(createTable.getProperties()).orElse(Map.of());
    return existing.getId().toString().equals(properties.get(TableProperties.UC_TABLE_ID))
        && NormalizedURL.from(createTable.getStorageLocation())
            .equals(NormalizedURL.from(existing.getUrl()))
        && Objects.equals(existing.getCreatedBy(), callerId)
        && Objects.equals(existing.getOwner(), callerId);
  }

  /**
   * Whether {@code table} is still as its create left it: no commit has been made to it through the
   * catalog, and none of its metadata has been updated.
   */
  private boolean isUnchangedSinceCreate(Session session, TableInfo table) {
    return Objects.equals(table.getCreatedAt(), table.getUpdatedAt())
        && repositories
                .getDeltaCommitRepository()
                .getUnbackfilledCommits(session, UUID.fromString(table.getTableId()))
                .latestTableVersion()
            == 0L;
  }

  /**
   * Whether {@code table} holds exactly what {@code createTable} stores: the name, the columns as
   * they are stored and read back, the comment, the view definition, the properties and the UniForm
   * metadata. A resent create that differs gets the usual create conflict instead of the table.
   */
  private static boolean isDescribedBy(
      TableInfo table,
      TableInfoDAO dao,
      CreateTable createTable,
      List<ColumnInfo> columnInfos,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields) {
    List<ColumnInfo> storedColumns =
        ColumnInfoDAO.toList(ColumnInfoDAO.fromList(columnInfos)).stream()
            .sorted(Comparator.comparing(ColumnInfo::getPosition))
            .toList();
    TableInfoDAO uniform = new TableInfoDAO();
    DeltaUniformUtils.applyToDao(uniform, uniformFields);
    return createTable.getName().equals(table.getName())
        && storedColumns.equals(table.getColumns())
        && Objects.equals(createTable.getComment(), table.getComment())
        && Objects.equals(createTable.getViewDefinition(), table.getViewDefinition())
        && Optional.ofNullable(createTable.getProperties())
            .orElse(Map.of())
            .equals(table.getProperties())
        && Objects.equals(uniform.getIcebergMetadataLocation(), dao.getIcebergMetadataLocation())
        && Objects.equals(
            uniform.getUniformIcebergConvertedDeltaVersion(),
            dao.getUniformIcebergConvertedDeltaVersion())
        && Objects.equals(
            uniform.getUniformIcebergConvertedDeltaTimestamp(),
            dao.getUniformIcebergConvertedDeltaTimestamp());
  }

  private static TableInfo toTableInfoWithProperties(
      Session session, TableInfoDAO dao, String catalogName, String schemaName) {
    TableInfo tableInfo = dao.toTableInfo(true, catalogName, schemaName);
    RepositoryUtils.attachProperties(
        tableInfo, TableInfo::setProperties, tableInfo.getTableId(), Constants.TABLE, session);
    return tableInfo;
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
    if (viewDeps.getDependencies().stream().anyMatch(Objects::isNull)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "view_dependencies must not contain null entries");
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
        omitProperties
            ? Map.of()
            : PropertyRepository.findPropertiesByEntityIds(
                session,
                tableInfoDAOList.stream().map(TableInfoDAO::getId).toList(),
                Constants.TABLE);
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
      TableInfo tableInfo = tableInfoDAO.toTableInfo(!omitColumns, catalogName, schemaName);
      List<PropertyDAO> properties = propertiesByTableId.get(tableInfoDAO.getId());
      if (properties != null) {
        tableInfo.setProperties(PropertyDAO.toMap(properties));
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

  /**
   * Partially updates a table in one transaction: transfers ownership, validating view recipients
   * against the locked table; renames it within its schema; and, for a view, changes its
   * definition, dependencies, columns, comment, or properties. A rename to the current name is a
   * no-op, as in {@link #renameTable(String, String, String, String)}. Omitted fields, and an empty
   * properties map or columns list, stay unchanged; a non-empty one replaces the stored set.
   * Setting view_definition also replaces the dependencies, since lineage belongs to the
   * definition: an omitted view_dependencies then stores none, as on create.
   *
   * @throws BaseException TABLE_NOT_FOUND if no table has the name; FAILED_PRECONDITION if
   *     view_definition or view_dependencies is set on a table that is not a view; UNIMPLEMENTED if
   *     comment, properties, or columns is set on one; INVALID_ARGUMENT if the updated view is
   *     invalid
   */
  public TableInfo updateTable(
      String fullName,
      UpdateTable updateTable,
      boolean canTransferViewToRecipient,
      Runnable beforeCommit) {
    String[] parts = ValidationUtils.splitFullName(fullName, 3, "Invalid table name: " + fullName);
    String newName = updateTable.getNewName();
    if (newName != null) {
      ValidationUtils.validateSqlObjectName(newName);
    }
    boolean isRename = newName != null && !newName.equals(parts[2]);
    String[] targetParts = isRename ? new String[] {parts[0], parts[1], newName} : parts;
    boolean updatesView = isViewUpdate(updateTable);
    if (isSet(updateTable.getColumns())) {
      updateTable
          .getColumns()
          .forEach(
              c -> {
                ColumnUtils.validateTypeJson(c, /* format= */ null);
                ColumnUtils.validateRequiredFields(c);
              });
    }
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          SchemaRepository schemas = repositories.getSchemaRepository();
          UUID schemaId =
              isRename
                  ? schemas.lockSchemaIdOrThrow(session, parts[0], parts[1])
                  : schemas.getSchemaIdOrThrow(session, parts[0], parts[1]);
          Supplier<BaseException> notFound =
              () -> new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + fullName);
          // A rename locks the row, so a drop that commits first makes it TABLE_NOT_FOUND rather
          // than an update of a row that is gone.
          TableInfoDAO dao =
              isRename
                  ? lockTable(session, schemaId, parts[2], notFound)
                  : findBySchemaIdAndName(session, schemaId, parts[2]);
          if (dao == null) {
            throw notFound.get();
          }
          if (updatesView) {
            // Lock by name too, so a concurrent rename or delete makes this miss the row.
            dao =
                RepositoryUtils.lockByKey(
                    session,
                    TableInfoDAO.class,
                    dao.getId(),
                    Map.of("name", parts[2]),
                    "table " + fullName,
                    () ->
                        new BaseException(
                            ErrorCode.TABLE_NOT_FOUND, "Table not found: " + fullName));
            requireViewForUpdate(dao, fullName, updateTable);
          }
          if (updateTable.getOwner() != null) {
            String owner =
                repositories
                    .getOwnershipRepository()
                    .updateOwner(session, dao, updateTable.getOwner(), beforeCommit);
            if (RepositoryUtils.isViewLike(dao.getType()) && !canTransferViewToRecipient) {
              throw new BaseException(
                  ErrorCode.PERMISSION_DENIED,
                  "Only a metastore admin can transfer a view, function, or model to another"
                      + " user.");
            }
            dao.setOwner(owner);
          }
          if (isRename) {
            requireTableNameAvailable(session, schemaId, newName);
            dao.setName(newName);
            // Validate the view fields against the renamed row, so a dependency on the old name
            // finds no table.
            session.flush();
          }
          if (updatesView) {
            updateView(session, dao, targetParts, updateTable);
          }
          if (updateTable.getOwner() != null || isRename || updatesView) {
            dao.setUpdatedAt(new Date());
            dao.setUpdatedBy(IdentityUtils.findPrincipalEmailAddress());
            session.flush();
          }
          TableInfo result = dao.toTableInfo(true, parts[0], parts[1]);
          RepositoryUtils.attachDependencies(
              result, dao, session, repositories.getDependencyRepository());
          return RepositoryUtils.attachProperties(
              result, TableInfo::setProperties, result.getTableId(), Constants.TABLE, session);
        },
        "Failed to update table " + fullName,
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  /** An empty map or list counts as not set, as in the other update RPCs. */
  private static boolean isSet(Object value) {
    return value != null
        && !(value instanceof Map<?, ?> map && map.isEmpty())
        && !(value instanceof Collection<?> collection && collection.isEmpty());
  }

  /**
   * Whether {@code update} sets a view field: definition, dependencies, columns, comment,
   * properties.
   */
  public static boolean isViewUpdate(UpdateTable update) {
    return Stream.of(
            update.getViewDefinition(),
            update.getViewDependencies(),
            update.getColumns(),
            update.getComment(),
            update.getProperties())
        .anyMatch(TableRepository::isSet);
  }

  private static void requireViewForUpdate(TableInfoDAO dao, String fullName, UpdateTable update) {
    if (RepositoryUtils.isViewLike(dao.getType())) {
      return;
    }
    // FAILED_PRECONDITION rather than INVALID_ARGUMENT: the request is valid, but the target is not
    // a view. Clients (e.g. the Spark connector) rely on the distinct code.
    if (update.getViewDefinition() != null || update.getViewDependencies() != null) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "Cannot update the view definition of "
              + fullName
              + ": it is a "
              + dao.getType()
              + ", not a view");
    }
    throw new BaseException(
        ErrorCode.UNIMPLEMENTED,
        "Updating the comment, properties, or columns of a "
            + dao.getType()
            + " table is not supported yet");
  }

  /** Rejects a dependency that names the view being updated. Names compare case-insensitively. */
  private static void rejectSelfReference(DependencyList dependencies, String[] viewParts) {
    if (dependencies == null || dependencies.getDependencies() == null) {
      return;
    }
    String viewName = String.join(".", viewParts);
    boolean namesView =
        dependencies.getDependencies().stream()
            .anyMatch(
                dep ->
                    dep != null
                        && dep.getTable() != null
                        && viewName.equalsIgnoreCase(dep.getTable().getTableFullName()));
    if (namesView) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "view_dependencies must not reference the view itself");
    }
  }

  /** Applies the view fields of {@code update} to the locked view {@code dao}. */
  private void updateView(Session session, TableInfoDAO dao, String[] parts, UpdateTable update) {
    boolean isMetricView = TableType.METRIC_VIEW.getValue().equals(dao.getType());
    boolean replacesDependencies =
        update.getViewDefinition() != null || update.getViewDependencies() != null;
    TableInfo current = dao.toTableInfo(true, parts[0], parts[1]);
    // Validate the view as it will be stored. Unchanged dependencies are not re-checked, so a
    // dropped dependency does not block a comment or property change.
    CreateTable updated =
        new CreateTable()
            .columns(isSet(update.getColumns()) ? update.getColumns() : current.getColumns())
            .viewDefinition(
                Optional.ofNullable(update.getViewDefinition()).orElse(current.getViewDefinition()))
            .viewDependencies(replacesDependencies ? update.getViewDependencies() : null);
    // Create cannot hit this, since the name is free until the view exists, but on update the
    // dependency check below would find the view itself.
    rejectSelfReference(update.getViewDependencies(), parts);
    if (isMetricView && replacesDependencies) {
      validateMetricView(session, updated);
    } else {
      validateViewLike(session, updated, isMetricView ? "metric view" : "view");
    }

    if (isSet(update.getColumns())) {
      List<ColumnInfoDAO> columns = ColumnInfoDAO.fromList(update.getColumns());
      columns.forEach(
          column -> {
            column.setId(UUID.randomUUID());
            column.setTable(dao);
          });
      // Delete the old columns before inserting the new ones, which reuse their positions.
      dao.getColumns().clear();
      session.flush();
      dao.getColumns().addAll(columns);
      dao.setColumnCount(columns.size());
    }
    if (isSet(update.getProperties())) {
      MutablePropertyMap properties = MutablePropertyMap.load(session, dao.getId());
      properties.removeAll(List.copyOf(properties.asMap().keySet()));
      properties.putAll(update.getProperties());
      properties.flush(session, dao.getId());
    }
    if (update.getComment() != null) {
      dao.setComment(update.getComment());
    }
    if (update.getViewDefinition() != null) {
      dao.setViewDefinition(update.getViewDefinition());
    }
    if (replacesDependencies) {
      DependencyDAO.DependentType dependentType = DependencyDAO.DependentType.TABLE;
      DependencyRepository dependencyRepository = repositories.getDependencyRepository();
      dependencyRepository.deleteDependencies(session, dao.getId(), dependentType);
      List<DependencyDAO> dependencies =
          Optional.ofNullable(update.getViewDependencies())
              .map(DependencyList::getDependencies)
              .orElse(List.of())
              .stream()
              .map(dep -> DependencyDAO.from(dep, dao.getId(), dependentType))
              .toList();
      dependencyRepository.createDependencies(session, dao.getId(), dependentType, dependencies);
    }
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
        catalog, schema, table, dao -> {}, /* shouldCleanUpStorageAndCommits= */ true);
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
        dao -> requireDeltaTable(dao, catalog, schema, table),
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
        dao -> {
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
      Consumer<TableInfoDAO> check,
      boolean shouldCleanUpStorageAndCommits) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories.getSchemaRepository().getSchemaIdOrThrow(session, catalog, schema);
          return deleteTable(session, schemaId, table, check, shouldCleanUpStorageAndCommits);
        },
        "Failed to delete table",
        /* readOnly= */ false,
        // The property read after the table lock must see the rows a commit that held the lock
        // wrote; at REPEATABLE READ (the MySQL default) it returns the snapshot from before the
        // wait.
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  TableInfoDAO deleteTable(Session session, UUID schemaId, String tableName) {
    return deleteTable(
        session, schemaId, tableName, dao -> {}, /* shouldCleanUpStorageAndCommits= */ true);
  }

  private TableInfoDAO deleteTable(
      Session session,
      UUID schemaId,
      String tableName,
      Consumer<TableInfoDAO> check,
      boolean shouldCleanUpStorageAndCommits) {
    // A commit rewrites the table's columns under this lock; waiting for it lets the column delete
    // below see the rows the commit wrote.
    TableInfoDAO tableInfoDAO =
        lockTable(session, schemaId, tableName, () -> tableNotFound(tableName));
    check.accept(tableInfoDAO);
    if (shouldCleanUpStorageAndCommits
        && TableType.MANAGED.getValue().equals(tableInfoDAO.getType())) {
      repositories
          .getStorageCleanupTaskRepository()
          .create(
              session,
              ManagedResourceType.forTable(tableInfoDAO),
              tableInfoDAO.getId(),
              tableInfoDAO.getName(),
              tableInfoDAO.getUrl())
          .setStorageRoot(tableInfoDAO.getRegistrationStorageRoot());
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
    // Delete the columns with one statement, not through the session's cascade. A commit can
    // replace the column rows while this drop waits for the lock; a DELETE reads the latest rows,
    // while the cascade first loads the columns with a plain read, which on MySQL REPEATABLE READ
    // returns the snapshot from before the wait and fails the drop on rows already gone.
    session
        .createMutationQuery("delete from ColumnInfoDAO where table.id = :id")
        .setParameter("id", tableInfoDAO.getId())
        .executeUpdate();
    RepositoryUtils.deleteByKey(
        session, tableInfoDAO, Map.of("name", tableName), () -> tableNotFound(tableName));
    return tableInfoDAO;
  }

  /**
   * Reads the table {@code tableName} in the schema with a write lock on its row until the
   * transaction ends, or throws {@code notFound} if it is absent or was dropped or renamed while
   * the lock was waited for. Lock order: the schema row, if needed, before this lock.
   */
  private TableInfoDAO lockTable(
      Session session, UUID schemaId, String tableName, Supplier<BaseException> notFound) {
    TableInfoDAO found = findBySchemaIdAndName(session, schemaId, tableName);
    if (found == null) {
      throw notFound.get();
    }
    return RepositoryUtils.lockByKey(
        session,
        TableInfoDAO.class,
        found.getId(),
        Map.of("name", tableName),
        "table " + tableName,
        notFound);
  }

  private static BaseException tableNotFound(String tableName) {
    return new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: " + tableName);
  }

  /**
   * Renames a table within the same schema. Locks the source row by its id and old name, so a drop
   * or rename that committed while this waited makes it throw {@link ErrorCode#TABLE_NOT_FOUND}
   * rather than act on another table. Throws {@link ErrorCode#TABLE_ALREADY_EXISTS} if the target
   * name is taken in the same schema. Writes only {@code name}, {@code updated_at} and {@code
   * updated_by}, so a commit that landed meanwhile keeps its columns. Renaming a table to its
   * current name is an idempotent no-op. Metadata-only: the table UUID, schema, and storage
   * location are all unchanged.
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
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID schemaId =
              repositories.getSchemaRepository().lockSchemaIdOrThrow(session, catalog, schema);
          TableInfoDAO tableInfoDAO =
              lockTable(session, schemaId, table, () -> tableNotFound(table));
          check.accept(tableInfoDAO);
          // Do the no-op check after the table lookup. A missing table must still return
          // TABLE_NOT_FOUND rather than succeed as a no-op.
          if (table.equals(newName)) {
            return null;
          }
          requireTableNameAvailable(session, schemaId, newName);
          // A HashMap: the caller id is null when authorization is off, which Map.of rejects.
          Map<String, Object> changes = new HashMap<>();
          changes.put("name", newName);
          changes.put("updatedAt", new Date());
          changes.put("updatedBy", callerId);
          RepositoryUtils.updateByKey(
              session, tableInfoDAO, Map.of("name", table), changes, () -> tableNotFound(table));
          return null;
        },
        "Failed to rename table " + catalog + "." + schema + "." + table,
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  private void requireTableNameAvailable(Session session, UUID schemaId, String name) {
    if (findBySchemaIdAndName(session, schemaId, name) != null) {
      throw new BaseException(ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + name);
    }
  }
}
