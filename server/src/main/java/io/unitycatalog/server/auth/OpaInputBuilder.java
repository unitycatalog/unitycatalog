package io.unitycatalog.server.auth;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.opensharing.Transactions;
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
import io.unitycatalog.server.persist.dao.GroupDAO;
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
import io.unitycatalog.server.utils.JsonUtils;
import jakarta.persistence.EntityManager;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/**
 * Builds OPA input from identity and resource metadata, without native grants or credentials. The
 * principal carries its groups as {@code groups}: {@code id}, {@code name} and, when set, {@code
 * external_id}, like the principal itself.
 */
class OpaInputBuilder {
  private final SessionFactory sessionFactory;

  OpaInputBuilder(SessionFactory sessionFactory) {
    this.sessionFactory = sessionFactory;
  }

  /** Builds an input envelope that must be bound to a privilege before it is sent. */
  ObjectNode build(UUID principalId, SecurableType resourceType, UUID resourceId) {
    return build(principalId, resourceType, resourceId, null);
  }

  ObjectNode build(
      UUID principalId, SecurableType resourceType, UUID resourceId, TableHierarchy table) {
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
          ArrayNode groups = principal.putArray("groups");
          groupsOf(session, user.getId())
              .forEach(
                  group -> {
                    ObjectNode node =
                        groups
                            .addObject()
                            .put("id", group.getId().toString())
                            .put("name", group.getName());
                    if (group.getExternalId() != null) {
                      node.put("external_id", group.getExternalId());
                    }
                  });
          input.set(
              "resource",
              table != null && resourceType != SecurableType.METASTORE
                  ? capturedResource(table, resourceType, resourceId)
                  : resource(session, resourceType, resourceId));
          return request;
        },
        "Could not build OPA authorization input",
        /* readOnly= */ true);
  }

  /** Binds a privilege in place on the request envelope returned by build. */
  void setPrivilege(ObjectNode request, Privileges privilege) {
    ((ObjectNode) request.get("input")).put("privilege", privilege.name());
  }

  /** The user's groups, by name, so the input is stable. */
  private static List<GroupDAO> groupsOf(Session session, UUID userId) {
    return session
        .createSelectionQuery(
            "FROM GroupDAO WHERE id IN (SELECT groupId FROM GroupMemberDAO WHERE userId = :userId)"
                + " ORDER BY name",
            GroupDAO.class)
        .setParameter("userId", userId)
        .list();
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
      // Read through OpenSharing's stores, so OpenSharing owns every query on its tables.
      case SHARE -> {
        ShareEntity share =
            new ShareStore(inSession(session))
                .findById(id)
                .orElseThrow(() -> unresolved(ShareEntity.class, id));
        yield withParents(describe(type, share.getId(), share.getName()));
      }
      case RECIPIENT -> {
        RecipientEntity recipient =
            new RecipientStore(inSession(session))
                .findById(id)
                .orElseThrow(() -> unresolved(RecipientEntity.class, id));
        yield withParents(describe(type, recipient.getId(), recipient.getName()));
      }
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

  /**
   * Runs OpenSharing's store reads in {@code session}, the transaction the input is built in, which
   * OpenSharing's {@link Transactions} lets a host do: one connection, and the share or recipient
   * read with the rest of the input.
   */
  private static Transactions inSession(Session session) {
    return new Transactions() {
      @Override
      public <T> T inTransaction(boolean readOnly, Function<EntityManager, T> work) {
        return work.apply(session);
      }
    };
  }
}
