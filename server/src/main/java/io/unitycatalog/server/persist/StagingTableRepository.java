package io.unitycatalog.server.persist;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateStagingTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.StagingTableInfo;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;

public class StagingTableRepository {
  private final SessionFactory sessionFactory;
  private final Repositories repositories;
  private final ServerProperties serverProperties;

  public StagingTableRepository(
      Repositories repositories, SessionFactory sessionFactory, ServerProperties serverProperties) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
    this.serverProperties = serverProperties;
  }

  private StagingTableDAO findByStagingLocation(Session session, NormalizedURL stagingLocation) {
    String hql = "FROM StagingTableDAO t WHERE t.stagingLocation = :stagingLocation";
    Query<StagingTableDAO> query = session.createQuery(hql, StagingTableDAO.class);
    query.setParameter("stagingLocation", stagingLocation.toString());
    return query.uniqueResult(); // Returns null if no result is found
  }

  private void validateIfAlreadyExists(
      Session session, UUID schemaId, String tableName, NormalizedURL stagingLocation) {
    // Check if table by the same name already exists. It's OK if a staging table with the same name
    // already exist.
    TableInfoDAO existingTable =
        repositories.getTableRepository().findBySchemaIdAndName(session, schemaId, tableName);
    if (existingTable != null) {
      throw new BaseException(ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + tableName);
    }
    // Also ensure that no staging table exists at the same location. This is almost impossible as
    // the generated path contains a newly generated random UUID. But still check for it anyway.
    StagingTableDAO existingStagingTableAtLocation =
        findByStagingLocation(session, stagingLocation);
    if (existingStagingTableAtLocation != null) {
      throw new BaseException(
          ErrorCode.TABLE_ALREADY_EXISTS, "Staging table already exists at: " + stagingLocation);
    }
  }

  private String getTableFullName(CreateStagingTable createStagingTable) {
    return createStagingTable.getCatalogName()
        + "."
        + createStagingTable.getSchemaName()
        + "."
        + createStagingTable.getName();
  }

  /**
   * Creates a new staging table in the specified schema.
   *
   * <p>A staging table is a temporary location used during managed table creation. It provides a
   * staging area where data can be written before finalizing the table creation. The staging
   * location is automatically generated and must be committed before the table becomes permanent.
   *
   * @param createStagingTable the request containing catalog name, schema name, and table name
   * @param format the format of the table being staged, either {@link DataSourceFormat#DELTA} or
   *     {@link DataSourceFormat#ICEBERG}. The files it stores under the staging location have to
   *     fit there.
   * @return StagingTableInfo containing the created staging table details including the staging
   *     location
   * @throws BaseException with ErrorCode.ALREADY_EXISTS if a regular table with the same name
   *     already exists in the schema
   * @throws BaseException with ErrorCode.CATALOG_NOT_FOUND or ErrorCode.SCHEMA_NOT_FOUND if the
   *     specified catalog or schema does not exist
   * @throws BaseException with ErrorCode.INVALID_ARGUMENT if the format is neither Delta nor
   *     Iceberg
   */
  public StagingTableInfo createStagingTable(
      CreateStagingTable createStagingTable, DataSourceFormat format) {
    serverProperties.checkManagedTableEnabled();
    ValidationUtils.validateSqlObjectName(createStagingTable.getName());
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    UUID stagingTableId = UUID.randomUUID();
    StorageLimits.Extent extent =
        switch (format) {
          case DELTA -> StorageLimits.Extent.MANAGED_DELTA_TABLE;
          case ICEBERG -> StorageLimits.Extent.ICEBERG_TABLE;
          default ->
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "Only Delta and Iceberg tables can be staged, not " + format + ".");
        };

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          ExternalLocationUtils.lockStorageAllocation(session);
          RepositoryUtils.CatalogAndSchemaDao catalogAndSchemaDao =
              RepositoryUtils.getCatalogAndSchemaDaoOrThrow(
                  session, createStagingTable.getCatalogName(), createStagingTable.getSchemaName());
          NormalizedURL parentStorageLocation =
              ExternalLocationUtils.getManagedStorageLocation(
                  catalogAndSchemaDao, this::getDefaultManagedTablesStorageRoot);
          NormalizedURL stagingLocation =
              ExternalLocationUtils.getManagedLocationForTable(
                  parentStorageLocation, stagingTableId);
          repositories
              .getStorageLocationValidator()
              .validateManagedLocation(
                  session, stagingLocation, Constants.MAX_STORAGE_LOCATION_LENGTH, extent);
          ExternalLocationUtils.validateNotOverlapWithRegisteredTables(session, stagingLocation);
          UUID schemaId = catalogAndSchemaDao.schemaInfoDAO().getId();
          validateIfAlreadyExists(session, schemaId, createStagingTable.getName(), stagingLocation);

          StagingTableDAO stagingTableDAO = new StagingTableDAO();
          stagingTableDAO.setDefaultFields();
          stagingTableDAO.setId(stagingTableId);
          stagingTableDAO.setSchemaId(schemaId);
          stagingTableDAO.setName(createStagingTable.getName());
          stagingTableDAO.setStagingLocation(stagingLocation.toString());
          stagingTableDAO.setDataSourceFormat(format.toString());
          stagingTableDAO.setCreatedBy(callerId);
          session.persist(stagingTableDAO);
          repositories
              .getOwnershipRepository()
              .initializeOwner(session, stagingTableId, callerId, schemaId);
          return stagingTableDAO.toStagingTableInfo(
              createStagingTable.getCatalogName(), createStagingTable.getSchemaName());
        },
        "Error creating table: " + getTableFullName(createStagingTable),
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Commits a staging table by marking it as finalized and associating it with a permanent table.
   *
   * <p>This method is called by TableRepository.createTable when a table is created using a staging
   * table location. It validates that the caller is the owner of the staging table and that the
   * staging table has not been previously committed.
   *
   * @param session the Hibernate session for database operations
   * @param callerId the identifier of the user attempting to commit the staging table
   * @param storageLocation the normalized storage location URL of the staging table to commit
   * @param schemaId the ID of the schema the table is being created in
   * @param tableName the name of the table being created
   * @param format the format of the table being created
   * @return StagingTableDAO the committed staging table data access object
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no staging table exists at the
   *     specified location
   * @throws BaseException with ErrorCode.PERMISSION_DENIED if the caller is not the owner of the
   *     staging table
   * @throws BaseException with ErrorCode.FAILED_PRECONDITION if the staging table has already been
   *     committed
   * @throws BaseException with ErrorCode.INVALID_ARGUMENT if the staging table was created for a
   *     different schema, table name or format
   */
  public StagingTableDAO commitStagingTable(
      Session session,
      String callerId,
      NormalizedURL storageLocation,
      UUID schemaId,
      String tableName,
      DataSourceFormat format) {
    serverProperties.checkManagedTableEnabled();
    StagingTableDAO stagingTableDAO = requireOwnedStagingTable(session, callerId, storageLocation);
    if (stagingTableDAO.isStageCommitted()) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION, "Staging table already committed: " + storageLocation);
    }
    requireStagedFor(stagingTableDAO, schemaId, tableName, format);

    // Commit the staging table
    Date now = new Date();
    stagingTableDAO.setStageCommitted(true);
    stagingTableDAO.setStageCommittedAt(now);
    stagingTableDAO.setAccessedAt(now);
    session.merge(stagingTableDAO);
    return stagingTableDAO;
  }

  /**
   * Returns the location of a staging table whose create has not committed yet. A committed staging
   * row stays behind with its table's ID and location, so it is skipped here: once the table
   * exists, or after it is dropped, its storage is reached through the table instead.
   *
   * @param stagingTableId the ID of the staging table
   * @return the staging table's location
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no staging table has the ID, or it is
   *     already committed
   */
  public NormalizedURL getUncommittedStagingLocation(UUID stagingTableId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          StagingTableDAO stagingTableDAO = session.get(StagingTableDAO.class, stagingTableId);
          if (stagingTableDAO == null || stagingTableDAO.isStageCommitted()) {
            throw new BaseException(
                ErrorCode.TABLE_NOT_FOUND,
                "No uncommitted staging table with id: " + stagingTableId);
          }
          return NormalizedURL.from(stagingTableDAO.getStagingLocation());
        },
        "Failed to get location of staging table",
        /* readOnly= */ true);
  }

  /**
   * Read-only pre-check for a staged-create commit: returns the staging table at the given
   * location, verifying it exists, is owned by the current caller and was staged for the table
   * being created. The Iceberg REST commit calls this before writing any metadata, so a managed
   * location the caller does not own (e.g. a fabricated {@code __unitystorage} path) is rejected
   * before a storage write happens. Committed-state and the authoritative ownership check are left
   * to {@link #commitStagingTable} in the create transaction, so a replay of an
   * already-materialized create still surfaces as the usual create conflict. That method also
   * repeats the staged-for check, against the schema the table is created in.
   *
   * @param catalogName the catalog of the table being created
   * @param schemaName the schema of the table being created
   * @param tableName the name of the table being created
   * @param format the format of the table being created
   * @param storageLocation the normalized storage location URL of the staging table
   * @return StagingTableDAO the owned staging table, as a detached read-only snapshot (its own
   *     transaction has closed; safe to read, not attached for writes)
   * @throws BaseException with ErrorCode.CATALOG_NOT_FOUND or ErrorCode.SCHEMA_NOT_FOUND if the
   *     catalog or schema of the table being created does not exist
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no staging table exists there
   * @throws BaseException with ErrorCode.PERMISSION_DENIED if the caller is not the owner
   * @throws BaseException with ErrorCode.INVALID_ARGUMENT if the staging table was created for a
   *     different catalog, schema, table name or format
   */
  public StagingTableDAO requireOwnedStagingTable(
      String catalogName,
      String schemaName,
      String tableName,
      DataSourceFormat format,
      NormalizedURL storageLocation) {
    serverProperties.checkManagedTableEnabled();
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          StagingTableDAO stagingTableDAO =
              requireOwnedStagingTable(session, callerId, storageLocation);
          requireStagedFor(
              stagingTableDAO,
              repositories
                  .getSchemaRepository()
                  .getSchemaIdOrThrow(session, catalogName, schemaName),
              tableName,
              format);
          return stagingTableDAO;
        },
        "Error validating staging table: " + storageLocation,
        /* readOnly= */ true);
  }

  /**
   * Returns the staging table at the given location, throwing if it is absent or owned by another
   * user. Shared by {@link #requireOwnedStagingTable(String, String, String, DataSourceFormat,
   * NormalizedURL)} (the read-only pre-check) and {@link #commitStagingTable} (the authoritative
   * commit) so both apply the same existence and ownership rules.
   *
   * @param session the Hibernate session for database operations
   * @param callerId the identifier of the user that must own the staging table
   * @param storageLocation the normalized storage location URL of the staging table
   * @return StagingTableDAO the staging table owned by the caller
   * @throws BaseException with ErrorCode.TABLE_NOT_FOUND if no staging table exists there
   * @throws BaseException with ErrorCode.PERMISSION_DENIED if the caller is not the owner
   */
  private StagingTableDAO requireOwnedStagingTable(
      Session session, String callerId, NormalizedURL storageLocation) {
    StagingTableDAO stagingTableDAO = findByStagingLocation(session, storageLocation);
    if (stagingTableDAO == null) {
      throw new BaseException(
          ErrorCode.TABLE_NOT_FOUND, "Staging table not found: " + storageLocation);
    }
    if (!Objects.equals(Names.lower(stagingTableDAO.getCreatedBy()), callerId)) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "User attempts to create table on a staging location without ownership: "
              + storageLocation);
    }
    return stagingTableDAO;
  }

  /**
   * Rejects a staging table that was created for another table. The match is exact and
   * case-sensitive, unlike name lookups that follow the database collation. Comparing the schema id
   * also covers the catalog, and a schema re-created under the same name, which gets a new id. A
   * staging table without a recorded format matches any format.
   */
  private static void requireStagedFor(
      StagingTableDAO stagingTableDAO, UUID schemaId, String tableName, DataSourceFormat format) {
    if (!Objects.equals(stagingTableDAO.getSchemaId(), schemaId)
        || !Objects.equals(stagingTableDAO.getName(), tableName)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Staging table at "
              + stagingTableDAO.getStagingLocation()
              + " was created for a different catalog, schema or table name. Create the managed"
              + " table with the catalog, schema and name used to stage it.");
    }
    String stagedFormat = stagingTableDAO.getDataSourceFormat();
    if (stagedFormat != null && !stagedFormat.equals(format.toString())) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "Staging table at %s was created for format %s, not %s. Stage the table again for"
                  + " %s.",
              stagingTableDAO.getStagingLocation(), stagedFormat, format, format));
    }
  }

  /**
   * Deletes the staging tables of a schema in the schema delete transaction. An uncommitted staging
   * table's location gets a storage cleanup task, since the client may have written files there,
   * and its id is returned so its grants are removed. A committed staging table only loses its row;
   * its table (same id) is handled by whichever schema contains it.
   *
   * @param session the Hibernate session of the schema delete
   * @param schemaId the id of the schema being deleted
   * @return the uncommitted staging tables, as tables of the schema
   */
  List<DeletedResource> deleteStagingTables(Session session, UUID schemaId) {
    List<DeletedResource> deleted = new ArrayList<>();
    // schema_id has no index, so the rows are found without a lock and then locked by id, in id
    // order.
    List<UUID> ids =
        session
            .createSelectionQuery(
                "SELECT id FROM StagingTableDAO WHERE schemaId = :schemaId ORDER BY id", UUID.class)
            .setParameter("schemaId", schemaId)
            .list();
    for (UUID id : ids) {
      // The schema lock, which createTable also takes before committing, orders this delete with
      // a commit. The row lock and the stageCommitted re-check are a backstop for a commit path
      // that skips the schema lock: a committed row keeps its grants and files.
      StagingTableDAO stagingTableDAO =
          RepositoryUtils.getForUpdate(session, StagingTableDAO.class, id);
      if (stagingTableDAO == null) {
        continue;
      }
      if (!stagingTableDAO.isStageCommitted()) {
        repositories
            .getStorageCleanupTaskRepository()
            .create(
                session,
                ManagedResourceType.STAGING_TABLE,
                stagingTableDAO.getId(),
                stagingTableDAO.getName(),
                stagingTableDAO.getStagingLocation());
        deleted.add(
            new DeletedResource(
                SecurableType.TABLE, stagingTableDAO.getId().toString(), schemaId.toString()));
      }
      session.remove(stagingTableDAO);
    }
    return deleted;
  }

  /**
   * Gets the default managed table storage root from server properties.
   *
   * <p>This is used as a fallback when neither the catalog nor schema has a managed storage
   * location configured. It's being deprecated.
   *
   * @return optional containing the storage root URL if configured in server properties
   */
  private Optional<NormalizedURL> getDefaultManagedTablesStorageRoot() {
    return Optional.ofNullable(serverProperties.get(ServerProperties.Property.TABLE_STORAGE_ROOT))
        .map(NormalizedURL::from);
  }
}
