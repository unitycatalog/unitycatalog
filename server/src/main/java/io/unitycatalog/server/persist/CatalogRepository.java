package io.unitycatalog.server.persist;

import static java.sql.Connection.TRANSACTION_READ_COMMITTED;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.ListCatalogsResponse;
import io.unitycatalog.server.model.ListSchemasResponse;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.UpdateCatalog;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.StorageLocationValidator;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CatalogRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(CatalogRepository.class);
  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private static final PagedListingHelper<CatalogInfoDAO> LISTING_HELPER =
      new PagedListingHelper<>(CatalogInfoDAO.class);

  public CatalogRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  public CatalogInfo addCatalog(CreateCatalog createCatalog) {
    ValidationUtils.validateSqlObjectName(createCatalog.getName());
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    Long createTime = System.currentTimeMillis();
    UUID catalogId = UUID.randomUUID();
    CatalogInfo catalogInfo =
        new CatalogInfo()
            .id(catalogId.toString())
            .comment(createCatalog.getComment())
            .name(createCatalog.getName())
            .owner(callerId)
            .createdAt(createTime)
            .createdBy(callerId)
            .updatedAt(createTime)
            .updatedBy(callerId)
            .properties(createCatalog.getProperties());
    NormalizedURL storageRoot = NormalizedURL.from(createCatalog.getStorageRoot());
    if (storageRoot != null) {
      // storageRoot, if set, is already authorized as a valid external location by CatalogService.
      StorageLocationValidator.validateNamesBucket(storageRoot);
      ExternalLocationUtils.validateNotSameOrUnderManagedStoragePrefix(storageRoot);
      NormalizedURL storageLocation =
          ExternalLocationUtils.getManagedLocationForCatalog(storageRoot, catalogId);
      catalogInfo.setStorageRoot(storageRoot.toString());
      catalogInfo.storageLocation(storageLocation.toString());
    }

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (storageRoot != null) {
            ExternalLocationUtils.lockStorageAllocation(session);
          }
          if (RepositoryUtils.getCatalogDaoOpt(session, createCatalog.getName()).isPresent()) {
            throw new BaseException(
                ErrorCode.CATALOG_ALREADY_EXISTS,
                "Catalog already exists: " + createCatalog.getName());
          }
          if (storageRoot != null) {
            ExternalLocationUtils.validateStorageRootNotInDataSecurable(session, storageRoot);
            ExternalLocationUtils.validateNotOverlapWithRegisteredTables(
                session, NormalizedURL.from(catalogInfo.getStorageLocation()));
            repositories
                .getStorageLocationValidator()
                .validateCatalogStorageRoot(session, storageRoot);
          }
          CatalogInfoDAO catalogInfoDAO = CatalogInfoDAO.from(catalogInfo);
          PropertyDAO.from(catalogInfo.getProperties(), catalogInfoDAO.getId(), Constants.CATALOG)
              .forEach(session::persist);
          session.persist(catalogInfoDAO);
          repositories
              .getOwnershipRepository()
              .initializeOwner(session, catalogInfoDAO.getId(), callerId);
          LOGGER.info("Added catalog: {}", catalogInfo.getName());
          return catalogInfo;
        },
        "Failed to add catalog",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  /**
   * Return the list of catalogs in ascending order of catalog name.
   *
   * @param maxResults
   * @param pageToken
   * @return
   */
  public ListCatalogsResponse listCatalogs(
      Optional<Integer> maxResults, Optional<String> pageToken) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> listCatalogs(session, maxResults, pageToken),
        "Failed to list catalogs",
        /* readOnly= */ true);
  }

  public ListCatalogsResponse listCatalogs(
      Session session, Optional<Integer> maxResults, Optional<String> pageToken) {
    List<CatalogInfoDAO> catalogInfoDAOList =
        LISTING_HELPER.listEntity(session, maxResults, pageToken, null);
    String nextPageToken = LISTING_HELPER.getNextPageToken(catalogInfoDAOList, maxResults);
    Map<UUID, List<PropertyDAO>> propertiesByCatalogId =
        PropertyRepository.findPropertiesByEntityIds(
            session,
            catalogInfoDAOList.stream().map(CatalogInfoDAO::getId).toList(),
            Constants.CATALOG);
    List<CatalogInfo> result = new ArrayList<>();
    for (CatalogInfoDAO catalogInfoDAO : catalogInfoDAOList) {
      CatalogInfo catalogInfo = catalogInfoDAO.toCatalogInfo();
      RepositoryUtils.attachProperties(
          catalogInfo,
          CatalogInfo::setProperties,
          propertiesByCatalogId.getOrDefault(catalogInfoDAO.getId(), List.of()));
      result.add(catalogInfo);
    }
    return new ListCatalogsResponse().catalogs(result).nextPageToken(nextPageToken);
  }

  public CatalogInfo getCatalog(String name) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          CatalogInfoDAO catalogInfoDAO = getCatalogDaoOrThrow(session, name);
          CatalogInfo catalogInfo = catalogInfoDAO.toCatalogInfo();
          return RepositoryUtils.attachProperties(
              catalogInfo,
              CatalogInfo::setProperties,
              catalogInfo.getId(),
              Constants.CATALOG,
              session);
        },
        "Failed to get catalog",
        /* readOnly= */ true);
  }

  public CatalogInfoDAO getCatalogDaoOrThrow(Session session, String name) {
    return RepositoryUtils.getCatalogDaoOpt(session, name).orElseThrow(() -> catalogNotFound(name));
  }

  private static BaseException catalogNotFound(String name) {
    return new BaseException(ErrorCode.CATALOG_NOT_FOUND, "Catalog not found: " + name);
  }

  /**
   * Locks the catalog row shared until the transaction ends, for a create of a schema in it: a
   * delete of the catalog waits for the create, and a create after the delete finds no catalog.
   */
  void lockCatalogForChildCreate(Session session, CatalogInfoDAO catalog) {
    RepositoryUtils.lockSharedByKey(
        session,
        CatalogInfoDAO.class,
        catalog.getId(),
        Map.of("name", catalog.getName()),
        "catalog " + catalog.getName(),
        () -> catalogNotFound(catalog.getName()));
  }

  private void lockCatalog(Session session, CatalogInfoDAO catalog, String name) {
    RepositoryUtils.lockByKey(
        session,
        CatalogInfoDAO.class,
        catalog.getId(),
        Map.of("name", name),
        "catalog " + name,
        () -> catalogNotFound(name));
  }

  public UUID getCatalogIdOrThrow(Session session, String catalogName) {
    CatalogInfoDAO catalogInfo = getCatalogDaoOrThrow(session, catalogName);
    return catalogInfo.getId();
  }

  public CatalogInfo updateCatalog(String name, UpdateCatalog updateCatalog) {
    return updateCatalog(name, updateCatalog, () -> {});
  }

  public CatalogInfo updateCatalog(
      String name, UpdateCatalog updateCatalog, Runnable beforeCommit) {
    String newName = updateCatalog.getNewName();
    if (newName != null) {
      ValidationUtils.validateSqlObjectName(newName);
    }
    boolean isRename = ValidationUtils.isRename(name, newName);
    String callerId = IdentityUtils.findPrincipalEmailAddress();

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          CatalogInfoDAO catalogInfoDAO = getCatalogDaoOrThrow(session, name);
          if (!isRename
              && updateCatalog.getOwner() == null
              && updateCatalog.getComment() == null
              && (updateCatalog.getProperties() == null
                  || updateCatalog.getProperties().isEmpty())) {
            CatalogInfo catalogInfo = catalogInfoDAO.toCatalogInfo();
            return RepositoryUtils.attachProperties(
                catalogInfo,
                CatalogInfo::setProperties,
                catalogInfo.getId(),
                Constants.CATALOG,
                session);
          }
          lockCatalog(session, catalogInfoDAO, name);
          // A HashMap: the caller id is null when authorization is off, which Map.of rejects.
          Map<String, Object> changes = new HashMap<>();
          if (updateCatalog.getOwner() != null) {
            changes.put(
                "owner",
                repositories
                    .getOwnershipRepository()
                    .updateOwner(session, catalogInfoDAO, updateCatalog.getOwner(), beforeCommit));
          }
          if (isRename && RepositoryUtils.getCatalogDaoOpt(session, newName).isPresent()) {
            throw new BaseException(
                ErrorCode.CATALOG_ALREADY_EXISTS, "Catalog already exists: " + newName);
          }
          if (isRename) {
            changes.put("name", newName);
          }
          if (updateCatalog.getComment() != null) {
            changes.put("comment", updateCatalog.getComment());
          }
          if (updateCatalog.getProperties() != null && !updateCatalog.getProperties().isEmpty()) {
            List<PropertyDAO> stored =
                PropertyRepository.findProperties(
                    session, catalogInfoDAO.getId(), Constants.CATALOG);
            List<PropertyDAO> replacement =
                PropertyDAO.from(
                    updateCatalog.getProperties(),
                    stored,
                    catalogInfoDAO.getId(),
                    Constants.CATALOG);
            RepositoryUtils.unavailableOnLockFailure(
                "catalog " + name,
                () -> {
                  stored.forEach(session::remove);
                  session.flush();
                  return null;
                });
            replacement.forEach(session::persist);
          }
          changes.put("updatedAt", new Date());
          changes.put("updatedBy", callerId);
          RepositoryUtils.updateByKey(
              session, catalogInfoDAO, Map.of("name", name), changes, () -> catalogNotFound(name));
          CatalogInfo catalogInfo = catalogInfoDAO.toCatalogInfo();
          return RepositoryUtils.attachProperties(
              catalogInfo,
              CatalogInfo::setProperties,
              catalogInfo.getId(),
              Constants.CATALOG,
              session);
        },
        "Failed to update catalog",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }

  public List<DeletedResource> deleteCatalog(String name, boolean force) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          CatalogInfoDAO catalogInfo = getCatalogDaoOrThrow(session, name);
          lockCatalog(session, catalogInfo, name);
          List<DeletedResource> deleted = new ArrayList<>();

          // First, check if there are any schemas in the catalog (to determine if force is needed)
          ListSchemasResponse initialSchemaCheck =
              repositories
                  .getSchemaRepository()
                  .listSchemas(
                      session,
                      catalogInfo.getId(),
                      catalogInfo.getName(),
                      Optional.of(1), // We just need to know if there are any schemas
                      Optional.empty());

          if (!initialSchemaCheck.getSchemas().isEmpty() && !force) {
            throw new BaseException(
                ErrorCode.FAILED_PRECONDITION,
                "Cannot delete catalog with schemas. Use force=true to force deletion.");
          }

          // If we're proceeding with force=true, delete all schemas with pagination
          if (force) {
            Supplier<BaseException> schemaVanished =
                () -> RepositoryUtils.concurrentModification("catalog " + name);
            String nextPageToken = null;
            do {
              ListSchemasResponse schemaResponse =
                  repositories
                      .getSchemaRepository()
                      .listSchemas(
                          session,
                          catalogInfo.getId(),
                          catalogInfo.getName(),
                          Optional.empty(), // Use default page size for efficiency
                          Optional.ofNullable(nextPageToken));

              // Process this page of schemas
              for (SchemaInfo schema : schemaResponse.getSchemas()) {
                deleted.addAll(
                    repositories
                        .getSchemaRepository()
                        .deleteSchema(
                            session,
                            UUID.fromString(schema.getSchemaId()),
                            catalogInfo.getId(),
                            catalogInfo.getName(),
                            schema.getName(),
                            force,
                            schemaVanished));
              }

              // Get the token for the next page
              nextPageToken = schemaResponse.getNextPageToken();
            } while (nextPageToken != null);
            if (RepositoryUtils.hasChildren(
                session, SchemaInfoDAO.class, "catalogId", catalogInfo.getId())) {
              throw schemaVanished.get();
            }
          }

          // Delete properties
          PropertyRepository.findProperties(session, catalogInfo.getId(), Constants.CATALOG)
              .forEach(session::remove);

          deleted.add(
              new DeletedResource(SecurableType.CATALOG, catalogInfo.getId().toString(), null));

          // Remove the catalog
          RepositoryUtils.deleteByKey(
              session, catalogInfo, Map.of("name", name), () -> catalogNotFound(name));
          LOGGER.info("Deleted catalog: {}", name);
          return deleted;
        },
        "Failed to delete catalog",
        /* readOnly= */ false,
        Optional.of(TRANSACTION_READ_COMMITTED));
  }
}
