package io.unitycatalog.server.auth.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.testdatabase.TestDatabases;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class UnityAccessUtilTest {
  private TestDatabase database;
  private Repositories repositories;
  private JCasbinAuthorizer authorizer;

  @BeforeEach
  void setUp() throws Exception {
    Properties values = new Properties();
    values.setProperty(Property.SERVER_ENV.getKey(), "test");
    values.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
    values.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "false");
    ServerProperties properties = new ServerProperties(values);
    database = TestDatabases.newDatabase();
    HibernateConfigurator configurator = database.hibernateConfigurator();
    repositories =
        new Repositories(
            configurator.getSessionFactory(),
            properties,
            null,
            UnaryOperator.identity(),
            null,
            Optional.empty());
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    authorizer = new JCasbinAuthorizer(configurator, properties);
  }

  @AfterEach
  void tearDown() {
    if (authorizer != null) {
      authorizer.close();
    }
    if (database != null) {
      database.close();
    }
  }

  @Test
  void bootstrapGrantsTheAdminMetastoreOwner() {
    new UnityAccessUtil(repositories).initializeAdmin(authorizer);

    assertThat(adminOwnsMetastore(authorizer)).isTrue();
  }

  @Test
  void adminCreatedByAServerThatStoppedBeforeItsNextStepStillOwnsTheMetastore() {
    // The server stops (is killed, or loses its database) right after it creates the admin user:
    // any authorizer call it makes next fails.
    UnityCatalogAuthorizer stopped =
        mock(
            UnityCatalogAuthorizer.class,
            invocation -> {
              throw new IllegalStateException("server stopped");
            });
    assertThatThrownBy(() -> new UnityAccessUtil(repositories).initializeAdmin(stopped))
        .hasMessage("server stopped");

    // The next start finds the admin and must leave it able to administer the server.
    authorizer.reloadAuthorizations();
    new UnityAccessUtil(repositories).initializeAdmin(authorizer);

    assertThat(adminOwnsMetastore(authorizer)).isTrue();
  }

  private boolean adminOwnsMetastore(UnityCatalogAuthorizer authorizer) {
    UUID adminId =
        UUID.fromString(repositories.getUserRepository().getUserByEmail("admin").getId());
    UUID metastoreId = repositories.getMetastoreRepository().getMetastoreId();
    return authorizer.authorize(adminId, SecurableType.METASTORE, metastoreId, Privileges.OWNER);
  }
}
