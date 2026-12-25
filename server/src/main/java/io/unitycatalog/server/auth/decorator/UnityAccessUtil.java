package io.unitycatalog.server.auth.decorator;

import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.OwnershipRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.model.CreateUser;
import java.util.UUID;

public class UnityAccessUtil {

  private final UserRepository userRepository;
  private final MetastoreRepository metastoreRepository;
  private final OwnershipRepository ownershipRepository;

  public UnityAccessUtil(Repositories repositories) {
    this.userRepository = repositories.getUserRepository();
    this.metastoreRepository = repositories.getMetastoreRepository();
    this.ownershipRepository = repositories.getOwnershipRepository();
  }

  /**
   * Returns the parent type in the stored authorization hierarchy, or null at a root.
   *
   * <p>Metastore ownership is checked separately; catalogs, external locations, credentials,
   * shares, and recipients have no stored parent.
   */
  public static SecurableType getHierarchyParentType(SecurableType type) {
    return switch (type) {
      case TABLE, VOLUME, FUNCTION, REGISTERED_MODEL -> SecurableType.SCHEMA;
      case SCHEMA -> SecurableType.CATALOG;
      case METASTORE, CATALOG, EXTERNAL_LOCATION, CREDENTIAL, SHARE, RECIPIENT -> null;
    };
  }

  public void initializeAdmin(UnityCatalogAuthorizer authorizer) {

    // If no admin user exists, lets create one and grant the admin as
    // the OWNER for this server. This is meant to allow a bootstrap
    // for the server and provide an admin account with which regular users
    // can be subsequently added.
    //
    // Note that if the user exists, we don't change it: bootstrap never re-enables the admin
    // or grants it OWNER again, so its current state and privileges stay as they are. While the
    // admin holds metastore OWNER and authorization is enabled, the SCIM users API refuses to
    // delete or deactivate it.

    try {
      userRepository.getUserByEmail("admin");
      return;
    } catch (BaseException e) {
      // Any other lookup error, such as an unreachable database, fails startup.
      if (e.getErrorCode() != ErrorCode.NOT_FOUND) {
        throw e;
      }
    }

    CreateUser createUser = CreateUser.builder().email("admin").name("Admin").build();

    // The admin and its metastore OWNER grant commit together. A server that stopped between the
    // two would leave an admin that the lookup above finds on every later start, and a metastore
    // that nobody owns.
    UUID metastoreId = metastoreRepository.getMetastoreId();
    try {
      userRepository.createUser(
          createUser,
          session ->
              ownershipRepository.initializeOwner(session, metastoreId, createUser.getEmail()));
    } catch (BaseException e) {
      // Another server created the admin, with its grant, after the lookup.
      if (e.getErrorCode() == ErrorCode.ALREADY_EXISTS) {
        return;
      }
      throw e;
    }

    authorizer.loadOwner(metastoreId);
  }
}
