package io.unitycatalog.server.auth;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.opensharing.recipient.RecipientEntity;
import io.opensharing.recipient.RecipientStore;
import io.opensharing.share.ShareEntity;
import io.opensharing.share.ShareStore;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.MetastoreDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.sharing.HibernateTransactions;
import io.unitycatalog.server.utils.JsonUtils;
import java.util.UUID;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/** Builds OPA input from identity and resource metadata, without native grants or credentials. */
class OpaInputBuilder {
  private final SessionFactory sessionFactory;
  private final ShareStore shares;
  private final RecipientStore recipients;

  OpaInputBuilder(SessionFactory sessionFactory) {
    this.sessionFactory = sessionFactory;
    HibernateTransactions transactions = new HibernateTransactions(sessionFactory);
    this.shares = new ShareStore(transactions);
    this.recipients = new RecipientStore(transactions);
  }

  /** Builds an input envelope that must be bound to a privilege before it is sent. */
  ObjectNode build(UUID principalId, SecurableType resourceType, UUID resourceId) {
    return build(principalId, resourceType, resourceId, null);
  }

  ObjectNode build(
      UUID principalId, SecurableType resourceType, UUID resourceId, TableHierarchy table) {
    // OpenSharing's stores read in a transaction of their own. A share or recipient is read here,
    // before the transaction below opens: inside it, the store would take a second connection
    // while this one is held.
    ObjectNode shared = sharedResource(resourceType, resourceId);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO user = required(session, UserDAO.class, principalId);
          ObjectNode request = JsonUtils.getInstance().createObjectNode();
          ObjectNode input = request.putObject("input");
          ObjectNode principal =
              input
                  .putObject("principal")
                  .put("id", user.getId().toString())
                  .put("email", user.getEmail());
          if (user.getExternalId() != null) {
            principal.put("external_id", user.getExternalId());
          }
          if (shared != null) {
            input.set("resource", shared);
          } else {
            input.set(
                "resource",
                table != null && resourceType != SecurableType.METASTORE
                    ? capturedResource(table, resourceType, resourceId)
                    : resource(session, resourceType, resourceId));
          }
          return request;
        },
        "Could not build OPA authorization input",
        /* readOnly= */ true);
  }

  /** Binds a privilege in place on the request envelope returned by build. */
  void setPrivilege(ObjectNode request, Privileges privilege) {
    ((ObjectNode) request.get("input")).put("privilege", privilege.name());
  }

  private ObjectNode resource(Session session, SecurableType type, UUID id) {
    return switch (type) {
      case METASTORE -> {
        required(session, MetastoreDAO.class, id);
        ObjectNode metastore =
            JsonUtils.getInstance()
                .createObjectNode()
                .put("id", id.toString())
                .put("type", type.name());
        metastore.putArray("parents");
        yield metastore;
      }
      case CATALOG -> withParents(type, required(session, CatalogInfoDAO.class, id));
      case SCHEMA -> {
        SchemaInfoDAO schema = required(session, SchemaInfoDAO.class, id);
        yield withParents(
            type,
            schema,
            describe(
                SecurableType.CATALOG,
                required(session, CatalogInfoDAO.class, schema.getCatalogId())));
      }
      case TABLE -> {
        TableInfoDAO table = session.get(TableInfoDAO.class, id);
        if (table != null) {
          yield dataResource(session, type, table, table.getSchemaId());
        }
        StagingTableDAO staging = required(session, StagingTableDAO.class, id);
        if (staging.isStageCommitted()) {
          // A create can commit after the table lookup above, so read the table again. If it is
          // still missing, the staging row belongs to a dropped table.
          TableInfoDAO committed = required(session, TableInfoDAO.class, id);
          yield dataResource(session, type, committed, committed.getSchemaId());
        }
        yield dataResource(session, type, staging, staging.getSchemaId());
      }
      case VOLUME -> {
        VolumeInfoDAO volume = required(session, VolumeInfoDAO.class, id);
        yield dataResource(session, type, volume, volume.getSchemaId());
      }
      case FUNCTION -> {
        FunctionInfoDAO function = required(session, FunctionInfoDAO.class, id);
        yield dataResource(session, type, function, function.getSchemaId());
      }
      case REGISTERED_MODEL -> {
        RegisteredModelInfoDAO model = required(session, RegisteredModelInfoDAO.class, id);
        yield dataResource(session, type, model, model.getSchemaId());
      }
      case EXTERNAL_LOCATION -> withParents(type, required(session, ExternalLocationDAO.class, id));
      case CREDENTIAL -> withParents(type, required(session, CredentialDAO.class, id));
      case SHARE, RECIPIENT ->
          throw new IllegalArgumentException("OpenSharing's stores hold this resource: " + type);
    };
  }

  /**
   * A share or recipient, read through OpenSharing's stores so that OpenSharing owns every query on
   * its tables, or null for any other type.
   */
  private ObjectNode sharedResource(SecurableType type, UUID id) {
    return switch (type) {
      case SHARE -> {
        ShareEntity share =
            shares.findById(id).orElseThrow(() -> unresolved(ShareEntity.class, id));
        yield withParents(describe(type, share.getId(), share.getName()));
      }
      case RECIPIENT -> {
        RecipientEntity recipient =
            recipients.findById(id).orElseThrow(() -> unresolved(RecipientEntity.class, id));
        yield withParents(describe(type, recipient.getId(), recipient.getName()));
      }
      default -> null;
    };
  }

  /** Reconstructs the same OPA resource shape from the table lookup's canonical metadata. */
  private ObjectNode capturedResource(TableHierarchy table, SecurableType type, UUID id) {
    ObjectNode catalog = describe(SecurableType.CATALOG, table.catalogId(), table.catalogName());
    ObjectNode resource =
        switch (type) {
          case CATALOG -> withParents(catalog);
          case SCHEMA -> withParents(describe(type, table.schemaId(), table.schemaName()), catalog);
          case TABLE ->
              withParents(
                  describe(type, table.tableId(), table.tableName()),
                  describe(SecurableType.SCHEMA, table.schemaId(), table.schemaName()),
                  catalog);
          default ->
              throw new IllegalArgumentException("Unexpected resource in table hierarchy: " + type);
        };
    if (!id.toString().equals(resource.get("id").textValue())) {
      throw new IllegalArgumentException("Resource ID does not match the captured table hierarchy");
    }
    return resource;
  }

  private ObjectNode dataResource(
      Session session, SecurableType type, IdentifiableDAO resource, UUID schemaId) {
    SchemaInfoDAO schema = required(session, SchemaInfoDAO.class, schemaId);
    CatalogInfoDAO catalog = required(session, CatalogInfoDAO.class, schema.getCatalogId());
    return withParents(
        type,
        resource,
        describe(SecurableType.SCHEMA, schema),
        describe(SecurableType.CATALOG, catalog));
  }

  private ObjectNode withParents(
      SecurableType type, IdentifiableDAO resource, ObjectNode... parents) {
    return withParents(describe(type, resource), parents);
  }

  private ObjectNode withParents(ObjectNode result, ObjectNode... parents) {
    ArrayNode parentNodes = result.putArray("parents");
    for (ObjectNode parent : parents) {
      parentNodes.add(parent);
    }
    return result;
  }

  private ObjectNode describe(SecurableType type, IdentifiableDAO resource) {
    return describe(type, resource.getId(), resource.getName());
  }

  private ObjectNode describe(SecurableType type, UUID id, String name) {
    return JsonUtils.getInstance()
        .createObjectNode()
        .put("id", id.toString())
        .put("type", type.name())
        .put("name", name);
  }

  private <T> T required(Session session, Class<T> type, UUID id) {
    T value = session.get(type, id);
    if (value == null) {
      throw unresolved(type, id);
    }
    return value;
  }

  private static BaseException unresolved(Class<?> type, UUID id) {
    return new BaseException(
        ErrorCode.NOT_FOUND,
        "Could not resolve authorization metadata: " + type.getSimpleName() + " " + id);
  }
}
