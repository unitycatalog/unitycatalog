package io.unitycatalog.server.persist;

import static java.sql.Connection.TRANSACTION_READ_COMMITTED;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.FunctionInfo;
import io.unitycatalog.server.model.ListFunctionsResponse;
import io.unitycatalog.server.model.ListRegisteredModelsResponse;
import io.unitycatalog.server.model.ListSchemasResponse;
import io.unitycatalog.server.model.ListTablesResponse;
import io.unitycatalog.server.model.ListVolumesResponseContent;
import io.unitycatalog.server.model.RegisteredModelInfo;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.UpdateSchema;
import io.unitycatalog.server.model.VolumeInfo;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.RepositoryUtils.CatalogAndSchemaNames;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

public class SchemaRepository {
  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private static final PagedListingHelper<SchemaInfoDAO> LISTING_HELPER =
      new PagedListingHelper<>(SchemaInfoDAO.class);
  private static final List<Class<?>> CHILD_TYPES =
      List.of(
          TableInfoDAO.class,
          VolumeInfoDAO.class,
          FunctionInfoDAO.class,
          RegisteredModelInfoDAO.class);

  public SchemaRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  public SchemaInfo createSchema(CreateSchema createSchema) {
    ValidationUtils.validateSqlObjectName(createSchema.getName());
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    NormalizedURL storageRoot = NormalizedURL.from(createSchema.getStorageRoot());

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (storageRoot != null) {
            ExternalLocationUtils.lockStorageAllocation(session);
          }
          CatalogInfoDAO catalogDAO =
              repositories
                  .getCatalogRepository()
                  .getCatalogDaoOrThrow(session, createSchema.getCatalogName());
          repositories.getCatalogRepository().lockCatalogForChildCreate(session, catalogDAO);
          validateSchemaNotExistInCatalog(session, catalogDAO.getId(), createSchema.getName());
          Long createTime = System.currentTimeMillis();
          UUID schemaId = UUID.randomUUID();
          SchemaInfo schemaInfo =
              new SchemaInfo()
                  .schemaId(schemaId.toString())
                  .name(createSchema.getName())
                  .catalogName(createSchema.getCatalogName())
                  .comment(createSchema.getComment())
                  .owner(callerId)
                  .createdAt(createTime)
                  .createdBy(callerId)
                  .updatedAt(createTime)
                  .updatedBy(callerId)
                  .properties(createSchema.getProperties());
          if (storageRoot != null) {
            // storageRoot, if set, is already authorized as a valid external location by
            // SchemaService.
            ExternalLocationUtils.validateNotSameOrUnderManagedStoragePrefix(storageRoot);
            repositories
                .getStorageLocationValidator()
                .validateSchemaStorageRoot(session, storageRoot);
            NormalizedURL storageLocation =
                ExternalLocationUtils.getManagedLocationForSchema(storageRoot, schemaId);
            ExternalLocationUtils.validateStorageRootNotInDataSecurable(session, storageRoot);
            ExternalLocationUtils.validateNotOverlapWithRegisteredTables(session, storageLocation);
            schemaInfo.setStorageRoot(storageRoot.toString());
            schemaInfo.setStorageLocation(storageLocation.toString());
          }
          SchemaInfoDAO schemaInfoDAO = SchemaInfoDAO.from(schemaInfo);
          schemaInfoDAO.setCatalogId(catalogDAO.getId());
          PropertyDAO.from(schemaInfo.getProperties(), schemaInfoDAO.getId(), Constants.SCHEMA)
              .forEach(session::persist);
          session.persist(schemaInfoDAO);
          repositories
              .getOwnershipRepository()
              .initializeOwner(session, schemaInfoDAO.getId(), callerId, catalogDAO.getId());
          addNamespaceData(schemaInfo, createSchema.getCatalogName());
          return schemaInfo;
        },
        "Failed to create schema",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  private void addNamespaceData(SchemaInfo schemaInfo, String catalogName) {
    schemaInfo.setCatalogName(catalogName);
    schemaInfo.setFullName(catalogName + "." + schemaInfo.getName());
  }

  private SchemaInfo convertFromDAO(Session session, SchemaInfoDAO schemaInfoDAO, String fullName) {
    return convertFromDAOInCatalog(
        session, schemaInfoDAO, splitSchemaFullName(fullName).catalogName());
  }

  private SchemaInfo convertFromDAOInCatalog(
      Session session, SchemaInfoDAO schemaInfoDAO, String catalogName) {
    SchemaInfo schemaInfo = schemaInfoDAO.toSchemaInfo();
    addNamespaceData(schemaInfo, catalogName);
    return RepositoryUtils.attachProperties(
        schemaInfo, SchemaInfo::setProperties, schemaInfo.getSchemaId(), Constants.SCHEMA, session);
  }

  public SchemaInfoDAO getSchemaDaoOrThrow(
      Session session, UUID catalogId, String catalogName, String schemaName) {
    return RepositoryUtils.getSchemaDaoOpt(session, catalogId, schemaName)
        .orElseThrow(() -> schemaNotFound(catalogName + "." + schemaName));
  }

  private static BaseException schemaNotFound(String fullName) {
    return new BaseException(ErrorCode.SCHEMA_NOT_FOUND, "Schema not found: " + fullName);
  }

  /**
   * Locks the schema row shared until the transaction ends, for a create of a child in it: a delete
   * of the schema waits for the create, and a create after the delete finds no schema.
   */
  void lockSchemaForChildCreate(
      Session session, UUID schemaId, String catalogName, String schemaName) {
    String fullName = catalogName + "." + schemaName;
    RepositoryUtils.lockSharedByKey(
        session,
        SchemaInfoDAO.class,
        schemaId,
        Map.of("name", schemaName),
        "schema " + fullName,
        () -> schemaNotFound(fullName));
  }

  public SchemaInfoDAO getSchemaDaoOrThrow(Session session, String catalogName, String schemaName) {
    return RepositoryUtils.getCatalogAndSchemaDaoOrThrow(session, catalogName, schemaName)
        .schemaInfoDAO();
  }

  public UUID getSchemaIdOrThrow(Session session, String catalogName, String schemaName) {
    SchemaInfoDAO schemaInfo = getSchemaDaoOrThrow(session, catalogName, schemaName);
    return schemaInfo.getId();
  }

  /**
   * Returns the named schema's id with a write lock on its row until the transaction ends. Taken
   * before a table name check, it makes concurrent table creates and renames in the schema check
   * and claim names one at a time; the table has no unique constraint on its name. Call it in a
   * READ COMMITTED transaction, so the check sees tables committed while the lock was waited for.
   * Lock order: the metastore row, if needed, before this lock.
   */
  public UUID lockSchemaIdOrThrow(Session session, String catalogName, String schemaName) {
    RepositoryUtils.CatalogAndSchemaDao names =
        RepositoryUtils.getCatalogAndSchemaDaoOrThrow(session, catalogName, schemaName);
    return lockSchema(
            session,
            names.catalogInfoDAO().getId(),
            names.schemaInfoDAO().getId(),
            catalogName,
            schemaName)
        .getId();
  }

  /**
   * Locks the schema row {@code schemaId} if it still has the given catalog and name, else throws
   * {@code SCHEMA_NOT_FOUND}.
   */
  private static SchemaInfoDAO lockSchema(
      Session session, UUID catalogId, UUID schemaId, String catalogName, String schemaName) {
    return RepositoryUtils.lockByKey(
        session,
        SchemaInfoDAO.class,
        schemaId,
        Map.of("catalogId", catalogId, "name", schemaName),
        "schema '" + catalogName + "." + schemaName + "'",
        () ->
            new BaseException(
                ErrorCode.SCHEMA_NOT_FOUND, "Schema not found: " + catalogName + "." + schemaName));
  }

  /**
   * Returns the catalog's name as it is now. A scalar query reads the database: the catalog entity
   * this session loaded by the name the request used may still hold a name a concurrent rename has
   * changed.
   */
  private static String currentCatalogName(Session session, UUID catalogId) {
    return session
        .createSelectionQuery("select name from CatalogInfoDAO where id = :id", String.class)
        .setParameter("id", catalogId)
        .getSingleResult();
  }

  /**
   * Returns the UUID of the named schema. Opens its own transaction, so callers that already have a
   * {@code Session} should use {@link #getSchemaIdOrThrow(Session, String, String)} directly.
   */
  public UUID getSchemaIdOrThrow(String catalogName, String schemaName) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> getSchemaIdOrThrow(session, catalogName, schemaName),
        "Failed to get schema id",
        /* readOnly= */ true);
  }

  private void validateSchemaNotExistInCatalog(Session session, UUID catalogId, String schemaName) {
    RepositoryUtils.getSchemaDaoOpt(session, catalogId, schemaName)
        .ifPresent(
            schemaInfoDAO -> {
              throw new BaseException(
                  ErrorCode.SCHEMA_ALREADY_EXISTS, "Schema already exists: " + schemaName);
            });
  }

  public SchemaInfoDAO getSchemaDaoOrThrow(Session session, String fullName) {
    CatalogAndSchemaNames names = splitSchemaFullName(fullName);
    return getSchemaDaoOrThrow(session, names.catalogName(), names.schemaName());
  }

  /**
   * Return the list of schemas in ascending order of schema name.
   *
   * @param catalogName
   * @param maxResults
   * @param pageToken
   * @return
   */
  public ListSchemasResponse listSchemas(
      String catalogName, Optional<Integer> maxResults, Optional<String> pageToken) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UUID catalogId =
              repositories.getCatalogRepository().getCatalogIdOrThrow(session, catalogName);
          return listSchemas(session, catalogId, catalogName, maxResults, pageToken);
        },
        "Failed to list schemas",
        /* readOnly= */ true);
  }

  public ListSchemasResponse listSchemas(
      Session session,
      UUID catalogId,
      String catalogName,
      Optional<Integer> maxResults,
      Optional<String> pageToken) {
    List<SchemaInfoDAO> schemaInfoDAOList =
        LISTING_HELPER.listEntity(session, maxResults, pageToken, catalogId);
    String nextPageToken = LISTING_HELPER.getNextPageToken(schemaInfoDAOList, maxResults);
    Map<UUID, List<PropertyDAO>> propertiesBySchemaId =
        PropertyRepository.findPropertiesByEntityIds(
            session,
            schemaInfoDAOList.stream().map(SchemaInfoDAO::getId).toList(),
            Constants.SCHEMA);
    List<SchemaInfo> result = new ArrayList<>();
    for (SchemaInfoDAO schemaInfoDAO : schemaInfoDAOList) {
      SchemaInfo schemaInfo = schemaInfoDAO.toSchemaInfo();
      RepositoryUtils.attachProperties(
          schemaInfo,
          SchemaInfo::setProperties,
          propertiesBySchemaId.getOrDefault(schemaInfoDAO.getId(), List.of()));
      addNamespaceData(schemaInfo, catalogName);
      result.add(schemaInfo);
    }
    return new ListSchemasResponse().schemas(result).nextPageToken(nextPageToken);
  }

  public SchemaInfo getSchema(String fullName) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          SchemaInfoDAO schemaInfoDAO = getSchemaDaoOrThrow(session, fullName);
          return convertFromDAO(session, schemaInfoDAO, fullName);
        },
        "Failed to get schema",
        /* readOnly= */ true);
  }

  /** Which of the requested property changes a schema was actually given. */
  public record PropertyChanges(Set<String> updated, Set<String> removed, Set<String> missing) {}

  /**
   * Applies a patch to a schema's properties: {@code updates} are set, {@code removals} are
   * dropped, and everything else is left alone. Unlike {@link #updateSchema}, which replaces the
   * whole map and reads an empty one as "nothing to do", this can remove a schema's last property.
   *
   * <p>The read and the write happen in one transaction, so two callers patching different keys
   * cannot lose each other's change.
   *
   * <p>{@code commentKey} names the key that stands for the schema's comment: setting it sets the
   * comment, and removing it clears the comment. A plain property of that name, which a schema can
   * hold from before, is dropped either way, so it cannot shadow the comment.
   *
   * <p>{@code locationKey} names the key that stands for the schema's storage root, which managed
   * tables are stored under and which cannot be moved: setting it, or removing it from a schema
   * that has a storage root, fails with {@link ErrorCode#UNIMPLEMENTED}. A schema without a storage
   * root may still hold a plain property of that name from before, which can be removed like any
   * other. The check runs on the schema read in this transaction, so a missing schema is reported
   * first.
   *
   * <p>The property rows are deleted before the schema row is written, whether or not the comment
   * changes, so two patches of one schema take their row locks in the same order.
   *
   * @param commentKey the key that is the schema's comment rather than a property
   * @param locationKey the key that is the schema's storage root rather than a property
   * @return the keys that were set, the keys that were removed, and the keys asked to be removed
   *     that the schema did not have
   */
  public PropertyChanges applyPropertyChanges(
      String fullName,
      Map<String, String> updates,
      Collection<String> removals,
      String commentKey,
      String locationKey) {
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          SchemaInfoDAO schemaInfoDAO = getSchemaDaoOrThrow(session, fullName);
          CatalogAndSchemaNames names = splitSchemaFullName(fullName);
          lockSchema(
              session,
              schemaInfoDAO.getCatalogId(),
              schemaInfoDAO.getId(),
              names.catalogName(),
              names.schemaName());
          if (updates.containsKey(locationKey)
              || (removals.contains(locationKey) && schemaInfoDAO.getStorageRoot() != null)) {
            throw new BaseException(
                ErrorCode.UNIMPLEMENTED,
                "The location of a namespace cannot be changed or removed: " + fullName);
          }
          List<PropertyDAO> stored =
              PropertyRepository.findProperties(session, schemaInfoDAO.getId(), Constants.SCHEMA);
          Map<String, String> properties = new HashMap<>();
          stored.forEach(property -> properties.put(property.getKey(), property.getValue()));

          // Split the comment key off the patch once; what is left are plain property changes.
          Map<String, String> propertyUpdates = new HashMap<>(updates);
          Set<String> propertyRemovals = new LinkedHashSet<>(removals);
          boolean setsComment = propertyUpdates.containsKey(commentKey);
          String comment = propertyUpdates.remove(commentKey);
          boolean removesComment = propertyRemovals.remove(commentKey);

          Set<String> removed = new LinkedHashSet<>();
          Set<String> missing = new LinkedHashSet<>();
          if (setsComment || removesComment) {
            boolean hadComment =
                properties.remove(commentKey) != null || schemaInfoDAO.getComment() != null;
            if (removesComment) {
              (hadComment ? removed : missing).add(commentKey);
            }
          }
          propertyRemovals.forEach(
              key -> (properties.remove(key) != null ? removed : missing).add(key));
          properties.putAll(propertyUpdates);

          // Only the properties this request sets are checked; the others are kept as stored.
          List<PropertyDAO> replacement =
              PropertyDAO.from(properties, stored, schemaInfoDAO.getId(), Constants.SCHEMA);
          removePropertyRows(session, stored, fullName);
          replacement.forEach(session::persist);
          // Changed only after the flush above, so the property rows are always locked first.
          Map<String, Object> changes = new HashMap<>();
          if (setsComment || removesComment) {
            changes.put("comment", comment);
          }
          changes.put("updatedAt", new Date());
          changes.put("updatedBy", callerId);
          RepositoryUtils.updateByKey(
              session,
              schemaInfoDAO,
              Map.of("catalogId", schemaInfoDAO.getCatalogId(), "name", names.schemaName()),
              changes,
              () -> schemaNotFound(fullName));
          return new PropertyChanges(new LinkedHashSet<>(updates.keySet()), removed, missing);
        },
        "Failed to update schema properties",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  /**
   * Removes the schema's property rows and flushes. The rows can be locked by a concurrent delete
   * of the schema, so a deadlock or lock timeout here is reported as a retryable 503.
   */
  private void removePropertyRows(Session session, List<PropertyDAO> stored, String fullName) {
    RepositoryUtils.unavailableOnLockFailure(
        "schema " + fullName,
        () -> {
          stored.forEach(session::remove);
          session.flush();
          return null;
        });
  }

  public SchemaInfo updateSchema(String fullName, UpdateSchema updateSchema) {
    return updateSchema(fullName, updateSchema, () -> {});
  }

  public SchemaInfo updateSchema(
      String fullName, UpdateSchema updateSchema, Runnable beforeCommit) {
    String newName = updateSchema.getNewName();
    if (newName != null) {
      ValidationUtils.validateSqlObjectName(newName);
    }
    CatalogAndSchemaNames names = splitSchemaFullName(fullName);
    boolean isRename = ValidationUtils.isRename(names.schemaName(), newName);
    String callerId = IdentityUtils.findPrincipalEmailAddress();

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          SchemaInfoDAO schemaInfoDAO = getSchemaDaoOrThrow(session, fullName);
          if (updateSchema.getComment() == null
              && updateSchema.getOwner() == null
              && !isRename
              && (updateSchema.getProperties() == null || updateSchema.getProperties().isEmpty())) {
            return convertFromDAO(session, schemaInfoDAO, fullName);
          }
          lockSchema(
              session,
              schemaInfoDAO.getCatalogId(),
              schemaInfoDAO.getId(),
              names.catalogName(),
              names.schemaName());
          Map<String, Object> changes = new HashMap<>();
          if (updateSchema.getOwner() != null) {
            changes.put(
                "owner",
                repositories
                    .getOwnershipRepository()
                    .updateOwner(session, schemaInfoDAO, updateSchema.getOwner(), beforeCommit));
          }
          if (isRename) {
            // Check under the schema's own catalog id, after the source is locked: the catalog
            // name may have changed since the schema was read.
            validateSchemaNotExistInCatalog(session, schemaInfoDAO.getCatalogId(), newName);
          }
          // Update the schema with new values
          if (updateSchema.getComment() != null) {
            changes.put("comment", updateSchema.getComment());
          }
          if (isRename) {
            changes.put("name", newName);
          }
          if (updateSchema.getProperties() != null && !updateSchema.getProperties().isEmpty()) {
            List<PropertyDAO> stored =
                PropertyRepository.findProperties(session, schemaInfoDAO.getId(), Constants.SCHEMA);
            List<PropertyDAO> replacement =
                PropertyDAO.from(
                    updateSchema.getProperties(), stored, schemaInfoDAO.getId(), Constants.SCHEMA);
            // A concurrent write of the same property rows, such as a namespace property update
            // that deletes them before it writes the schema row, can deadlock with this one.
            removePropertyRows(session, stored, fullName);
            replacement.forEach(session::persist);
          }
          changes.put("updatedAt", new Date());
          changes.put("updatedBy", callerId);
          RepositoryUtils.updateByKey(
              session,
              schemaInfoDAO,
              Map.of("catalogId", schemaInfoDAO.getCatalogId(), "name", names.schemaName()),
              changes,
              () -> schemaNotFound(fullName));
          return convertFromDAOInCatalog(
              session, schemaInfoDAO, currentCatalogName(session, schemaInfoDAO.getCatalogId()));
        },
        "Failed to update schema",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  public List<DeletedResource> deleteSchema(String fullName, boolean force) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          CatalogAndSchemaNames names = splitSchemaFullName(fullName);
          CatalogInfoDAO catalog =
              repositories
                  .getCatalogRepository()
                  .getCatalogDaoOrThrow(session, names.catalogName());
          return deleteSchema(
              session, catalog.getId(), names.catalogName(), names.schemaName(), force);
        },
        "Failed to delete schema",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  private List<DeletedResource> deleteChildTables(
      Session session, UUID schemaId, String catalogName, String schemaName, boolean force) {
    List<DeletedResource> deleted = new ArrayList<>();
    Supplier<BaseException> childVanished = childVanished(catalogName, schemaName);
    // first check if there are any child tables
    List<TableInfo> tables =
        repositories
            .getTableRepository()
            .listTables(
                session,
                schemaId,
                catalogName,
                schemaName,
                Optional.of(1),
                Optional.empty(),
                true,
                true)
            .getTables();
    if (tables != null && !tables.isEmpty()) {
      if (!force) {
        throw new BaseException(ErrorCode.FAILED_PRECONDITION, "Cannot delete schema with tables");
      }
      String nextToken = null;
      do {
        ListTablesResponse listTablesResponse =
            repositories
                .getTableRepository()
                .listTables(
                    session,
                    schemaId,
                    catalogName,
                    schemaName,
                    Optional.empty(),
                    Optional.ofNullable(nextToken),
                    true,
                    true);
        for (TableInfo tableInfo : listTablesResponse.getTables()) {
          deleted.add(
              new DeletedResource(
                  SecurableType.TABLE, tableInfo.getTableId(), schemaId.toString()));
          repositories
              .getTableRepository()
              .deleteTable(
                  session,
                  UUID.fromString(tableInfo.getTableId()),
                  tableInfo.getName(),
                  childVanished);
        }
        nextToken = listTablesResponse.getNextPageToken();
      } while (nextToken != null);
    }
    return deleted;
  }

  private List<DeletedResource> deleteChildVolumes(
      Session session, UUID schemaId, String catalogName, String schemaName, boolean force) {
    List<DeletedResource> deleted = new ArrayList<>();
    Supplier<BaseException> childVanished = childVanished(catalogName, schemaName);
    // first check if there are any child volumes
    List<VolumeInfo> volumes =
        repositories
            .getVolumeRepository()
            .listVolumes(
                session, schemaId, catalogName, schemaName, Optional.of(1), Optional.empty())
            .getVolumes();
    if (volumes != null && !volumes.isEmpty()) {
      if (!force) {
        throw new BaseException(ErrorCode.FAILED_PRECONDITION, "Cannot delete schema with volumes");
      }
      String nextToken = null;
      do {
        ListVolumesResponseContent listVolumesResponse =
            repositories
                .getVolumeRepository()
                .listVolumes(
                    session,
                    schemaId,
                    catalogName,
                    schemaName,
                    Optional.empty(),
                    Optional.ofNullable(nextToken));
        for (VolumeInfo volumeInfo : listVolumesResponse.getVolumes()) {
          deleted.add(
              new DeletedResource(
                  SecurableType.VOLUME, volumeInfo.getVolumeId(), schemaId.toString()));
          repositories
              .getVolumeRepository()
              .deleteVolume(
                  session,
                  UUID.fromString(volumeInfo.getVolumeId()),
                  volumeInfo.getName(),
                  childVanished);
        }
        nextToken = listVolumesResponse.getNextPageToken();
      } while (nextToken != null);
    }
    return deleted;
  }

  private List<DeletedResource> deleteChildFunctions(
      Session session, UUID schemaId, String catalogName, String schemaName, boolean force) {
    List<DeletedResource> deleted = new ArrayList<>();
    Supplier<BaseException> childVanished = childVanished(catalogName, schemaName);
    // first check if there are any child functions
    List<FunctionInfo> functions =
        repositories
            .getFunctionRepository()
            .listFunctions(
                session, schemaId, catalogName, schemaName, Optional.of(1), Optional.empty())
            .getFunctions();
    if (functions != null && !functions.isEmpty()) {
      if (!force) {
        throw new BaseException(
            ErrorCode.FAILED_PRECONDITION, "Cannot delete schema with functions");
      }
      String nextToken = null;
      do {
        ListFunctionsResponse listFunctionsResponse =
            repositories
                .getFunctionRepository()
                .listFunctions(
                    session,
                    schemaId,
                    catalogName,
                    schemaName,
                    Optional.empty(),
                    Optional.ofNullable(nextToken));
        for (FunctionInfo functionInfo : listFunctionsResponse.getFunctions()) {
          deleted.add(
              new DeletedResource(
                  SecurableType.FUNCTION, functionInfo.getFunctionId(), schemaId.toString()));
          repositories
              .getFunctionRepository()
              .deleteFunction(
                  session,
                  UUID.fromString(functionInfo.getFunctionId()),
                  functionInfo.getName(),
                  childVanished);
        }
        nextToken = listFunctionsResponse.getNextPageToken();
      } while (nextToken != null);
    }
    return deleted;
  }

  private List<DeletedResource> deleteChildModels(
      Session session, UUID schemaId, String catalogName, String schemaName, boolean force) {
    List<DeletedResource> deleted = new ArrayList<>();
    Supplier<BaseException> childVanished = childVanished(catalogName, schemaName);
    // first check if there are any child Models
    List<RegisteredModelInfo> registeredModels =
        repositories
            .getModelRepository()
            .listRegisteredModels(
                session, schemaId, catalogName, schemaName, Optional.of(1), Optional.empty())
            .getRegisteredModels();
    if (registeredModels != null && !registeredModels.isEmpty()) {
      if (!force) {
        throw new BaseException(ErrorCode.FAILED_PRECONDITION, "Cannot delete schema with models");
      }
      String nextToken = null;
      do {
        ListRegisteredModelsResponse listRegisteredModelsResponse =
            repositories
                .getModelRepository()
                .listRegisteredModels(
                    session,
                    schemaId,
                    catalogName,
                    schemaName,
                    Optional.empty(),
                    Optional.ofNullable(nextToken));
        for (RegisteredModelInfo registeredModelInfo :
            listRegisteredModelsResponse.getRegisteredModels()) {
          deleted.add(
              new DeletedResource(
                  SecurableType.REGISTERED_MODEL,
                  registeredModelInfo.getId(),
                  schemaId.toString()));
          repositories
              .getModelRepository()
              .deleteRegisteredModel(
                  session,
                  UUID.fromString(registeredModelInfo.getId()),
                  catalogName + "." + schemaName + "." + registeredModelInfo.getName(),
                  true,
                  childVanished);
        }
        nextToken = listRegisteredModelsResponse.getNextPageToken();
      } while (nextToken != null);
    }
    return deleted;
  }

  /** What a cascade throws when a child it listed has since been renamed or dropped. */
  private static Supplier<BaseException> childVanished(String catalogName, String schemaName) {
    return () -> RepositoryUtils.concurrentModification("schema " + catalogName + "." + schemaName);
  }

  /**
   * Deletes a schema in the caller's READ COMMITTED transaction. Locks the catalog and then the
   * schema so the child checks see registrations that commit while deletion waits.
   */
  public List<DeletedResource> deleteSchema(
      Session session, UUID catalogId, String catalogName, String schemaName, boolean force) {
    RepositoryUtils.lockByKey(
        session,
        CatalogInfoDAO.class,
        catalogId,
        Map.of("name", catalogName),
        "catalog '" + catalogName + "'",
        () -> new BaseException(ErrorCode.CATALOG_NOT_FOUND, "Catalog not found: " + catalogName));
    SchemaInfoDAO schemaInfo = getSchemaDaoOrThrow(session, catalogId, catalogName, schemaName);
    return deleteSchema(
        session,
        schemaInfo.getId(),
        catalogId,
        catalogName,
        schemaName,
        force,
        () -> schemaNotFound(catalogName + "." + schemaName));
  }

  /**
   * Deletes the schema {@code schemaId} named {@code schemaName}; {@code notFound} is thrown if no
   * such row exists, for example because it was renamed or dropped since the caller found it. A
   * child that is renamed or dropped while the schema is deleted, or created behind the listing,
   * fails the delete closed.
   */
  List<DeletedResource> deleteSchema(
      Session session,
      UUID schemaId,
      UUID catalogId,
      String catalogName,
      String schemaName,
      boolean force,
      Supplier<BaseException> notFound) {
    String fullName = catalogName + "." + schemaName;
    // The catalog id is part of the key, so a schema under another catalog is not found.
    Map<String, Object> key = Map.of("catalogId", catalogId, "name", schemaName);
    SchemaInfoDAO schemaInfo =
        RepositoryUtils.lockByKey(
            session, SchemaInfoDAO.class, schemaId, key, "schema " + fullName, notFound);
    List<DeletedResource> deleted = new ArrayList<>();
    deleted.addAll(deleteChildTables(session, schemaId, catalogName, schemaName, force));
    deleted.addAll(deleteChildVolumes(session, schemaId, catalogName, schemaName, force));
    deleted.addAll(deleteChildFunctions(session, schemaId, catalogName, schemaName, force));
    deleted.addAll(deleteChildModels(session, schemaId, catalogName, schemaName, force));
    deleted.addAll(repositories.getStagingTableRepository().deleteStagingTables(session, schemaId));
    for (Class<?> childType : CHILD_TYPES) {
      if (RepositoryUtils.hasChildren(session, childType, "schemaId", schemaId)) {
        throw childVanished(catalogName, schemaName).get();
      }
    }
    PropertyRepository.findProperties(session, schemaId, Constants.SCHEMA).forEach(session::remove);
    deleted.add(
        new DeletedResource(SecurableType.SCHEMA, schemaId.toString(), catalogId.toString()));
    RepositoryUtils.deleteByKey(session, schemaInfo, key, notFound);
    return deleted;
  }

  public CatalogAndSchemaNames splitSchemaFullName(String fullName) {
    String[] namespace =
        ValidationUtils.splitFullName(fullName, 2, "Invalid schema full name: " + fullName);
    return new CatalogAndSchemaNames(namespace[0], namespace[1]);
  }
}
