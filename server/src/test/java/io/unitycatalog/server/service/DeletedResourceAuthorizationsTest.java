package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.TABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Clearing the Casbin rules of the resources a cascade delete of a schema or catalog removed. */
public class DeletedResourceAuthorizationsTest {
  private static final int OTHER_TABLES = 20_000;
  private static final int DELETED_TABLES = 2_000;

  @TempDatabase private TestDatabase testDatabase;
  private HibernateConfigurator hibernateConfigurator;
  private ServerProperties serverProperties;

  private final UUID owner = UUID.randomUUID();
  private final UUID reader = UUID.randomUUID();
  private final UUID catalog = UUID.randomUUID();
  private final UUID keptSchema = UUID.randomUUID();
  private final UUID keptTable = UUID.randomUUID();
  private final UUID droppedSchema = UUID.randomUUID();
  private final List<UUID> droppedTables = new ArrayList<>();

  @BeforeEach
  void setUp() {
    Properties properties = new Properties();
    properties.setProperty(Property.SERVER_ENV.getKey(), "test");
    properties.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "false");
    serverProperties = new ServerProperties(properties);
    hibernateConfigurator = testDatabase.hibernateConfigurator();
  }

  /**
   * Every table has an OWNER rule and a link to its schema, so a metastore with tens of thousands
   * of objects has tens of thousands of rules. Dropping a schema with thousands of tables must not
   * take time in proportion to the dropped tables times all those rules: on a server, that request
   * outlives the request timeout and the client gets a 500 while the cleanup goes on.
   */
  @Test
  void cascadeDeleteDoesNotSlowDownWithTheNumberOfRules() throws Exception {
    populate();
    List<DeletedResource> deleted = new ArrayList<>();
    for (UUID table : droppedTables) {
      deleted.add(new DeletedResource(TABLE, table.toString(), droppedSchema.toString()));
    }
    deleted.add(
        new DeletedResource(SecurableType.SCHEMA, droppedSchema.toString(), catalog.toString()));
    long rulesBefore = countRules();

    try (JCasbinAuthorizer authorizer =
        new JCasbinAuthorizer(hibernateConfigurator, serverProperties)) {
      Service service = new Service(authorizer);
      long start = System.nanoTime();
      service.clearDeleted(deleted);
      Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

      // Removing the rules of each deleted resource in turn took about 42 seconds here.
      assertThat(elapsed).isLessThan(Duration.ofSeconds(20));
      assertCleared(authorizer);

      // The rules are deleted from the database too, and the swapped-in enforcer still saves.
      authorizer.grantAuthorization(reader, keptTable, Privileges.MODIFY);
    }
    // Each dropped table had an OWNER rule and a link; the schema had an OWNER rule, a USE SCHEMA
    // grant and a link to its catalog. One grant was added afterwards.
    assertThat(countRules()).isEqualTo(rulesBefore - 2L * DELETED_TABLES - 3 - 1 + 1);
    try (JCasbinAuthorizer restarted =
        new JCasbinAuthorizer(hibernateConfigurator, serverProperties)) {
      assertCleared(restarted);
      assertThat(restarted.listAuthorizations(reader, keptTable))
          .containsExactlyInAnyOrder(Privileges.SELECT, Privileges.MODIFY);
    }
  }

  private void assertCleared(JCasbinAuthorizer authorizer) {
    for (UUID table : List.of(droppedTables.get(0), droppedTables.get(DELETED_TABLES - 1))) {
      assertThat(authorizer.listAuthorizations(table)).isEmpty();
      assertThat(authorizer.getHierarchyParent(table)).isNull();
    }
    assertThat(authorizer.listAuthorizations(droppedSchema)).isEmpty();
    assertThat(authorizer.getHierarchyParent(droppedSchema)).isNull();
    assertThat(authorizer.authorize(reader, TABLE, droppedTables.get(0), Privileges.SELECT))
        .isFalse();
    assertThat(authorizer.listAuthorizations(keptTable)).hasSize(2);
    assertThat(authorizer.getHierarchyParent(keptTable)).isEqualTo(keptSchema);
    assertThat(authorizer.getHierarchyParent(keptSchema)).isEqualTo(catalog);
    assertThat(authorizer.authorize(reader, TABLE, keptTable, Privileges.SELECT)).isTrue();
    assertThat(authorizer.authorize(reader, TABLE, keptTable, Privileges.USE_CATALOG)).isTrue();
  }

  private void populate() throws Exception {
    // Starting an authorizer creates the casbin_rule table.
    new JCasbinAuthorizer(hibernateConfigurator, serverProperties).close();
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection();
        PreparedStatement insert =
            connection.prepareStatement(
                "INSERT INTO casbin_rule (ptype, v0, v1, v2) VALUES (?, ?, ?, ?)")) {
      addRule(insert, "g2", catalog, keptSchema, null);
      addRule(insert, "g2", catalog, droppedSchema, null);
      addRule(insert, "p", owner, catalog, Privileges.OWNER);
      addRule(insert, "p", owner, keptSchema, Privileges.OWNER);
      addRule(insert, "p", owner, droppedSchema, Privileges.OWNER);
      addRule(insert, "p", reader, catalog, Privileges.USE_CATALOG);
      addRule(insert, "p", reader, droppedSchema, Privileges.USE_SCHEMA);
      addTable(insert, keptSchema, keptTable);
      addRule(insert, "p", reader, keptTable, Privileges.SELECT);
      for (int i = 0; i < OTHER_TABLES; i++) {
        addTable(insert, keptSchema, UUID.randomUUID());
      }
      for (int i = 0; i < DELETED_TABLES; i++) {
        UUID table = UUID.randomUUID();
        droppedTables.add(table);
        addTable(insert, droppedSchema, table);
      }
      addRule(insert, "p", reader, droppedTables.get(0), Privileges.SELECT);
      insert.executeBatch();
      connection.commit();
    }
  }

  private static void addTable(PreparedStatement insert, UUID schema, UUID table)
      throws SQLException {
    addRule(insert, "p", UUID.randomUUID(), table, Privileges.OWNER);
    addRule(insert, "g2", schema, table, null);
  }

  private static void addRule(
      PreparedStatement insert, String ptype, UUID first, UUID second, Privileges privilege)
      throws SQLException {
    insert.setString(1, ptype);
    insert.setString(2, first.toString());
    insert.setString(3, second.toString());
    insert.setString(4, privilege == null ? null : privilege.getValue());
    insert.addBatch();
  }

  private long countRules() throws SQLException {
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT count(*) FROM casbin_rule")) {
      result.next();
      return result.getLong(1);
    }
  }

  private static class Service extends AuthorizedService {
    Service(JCasbinAuthorizer authorizer) {
      super(authorizer, mock(Repositories.class), mock(ServerProperties.class));
    }

    void clearDeleted(List<DeletedResource> deleted) {
      clearDeletedResourceAuthorizations(deleted);
    }
  }
}
