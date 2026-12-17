package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import jakarta.persistence.metamodel.EntityType;
import java.util.List;
import org.hibernate.cfg.Configuration;
import org.hibernate.cfg.JdbcSettings;
import org.hibernate.cfg.SchemaToolingSettings;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The steps build the schema Hibernate builds from the entities. Runs with {@code
 * UC_TEST_MIGRATION_CHECKS=true}.
 */
@EnabledIfEnvironmentVariable(named = "UC_TEST_MIGRATION_CHECKS", matches = "true")
public class BaselineMatchesEntitiesTest {

  @TempDatabase(empty = true)
  TestDatabase fromSteps;

  @TempDatabase(empty = true)
  TestDatabase fromEntities;

  /** Each track's steps build the schema of the entities that use its tables. */
  @ParameterizedTest
  @EnumSource(SchemaTrack.class)
  void stepsBuildTheEntitySchema(SchemaTrack track) {
    new SchemaMigrator(fromSteps.dataSource(), track).upgradeSchema();
    // Hibernate builds the second from the server's entities, OpenSharing's included as with
    // server.opensharing.enabled. The server's configurator refuses to let Hibernate change the
    // schema, so this test runs Hibernate on those entities itself.
    Configuration entities = new Configuration();
    fromEntities
        .openHibernateConfigurator(fromEntities.hibernateProperties(), true)
        .getSessionFactory()
        .getMetamodel()
        .getEntities()
        .stream()
        .map(EntityType::getJavaType)
        .forEach(entities::addAnnotatedClass);
    // "update", as the baseline release ran: unlike "create", it names the unique constraints.
    entities.setProperty(SchemaToolingSettings.HBM2DDL_AUTO, "update");
    // MySQL rejects one index of the entities (key too long); the baseline schema never had it. The
    // other databases stop on the first entity DDL error.
    entities.setProperty(
        SchemaToolingSettings.HBM2DDL_HALT_ON_ERROR,
        String.valueOf(DatabaseKind.of(fromEntities.dataSource()) != DatabaseKind.MYSQL));
    entities
        .getProperties()
        .put(JdbcSettings.JAKARTA_NON_JTA_DATASOURCE, fromEntities.dataSource());
    entities.buildSessionFactory().close();
    // OpenSharing stores its enums as varchar through converters, so that a later version can add a
    // value without a schema change, and its own schema checks none of them. Hibernate derives
    // checks from those enums anyway, which the steps leave out as OpenSharing's schema does.
    List<String> entitySchema =
        SchemaSnapshot.of(fromEntities.dataSource(), track).entries().stream()
            .filter(entry -> !entry.startsWith("check os_"))
            .toList();
    // On a mismatch, AssertJ also lists the missing and unexpected entries.
    assertThat(SchemaSnapshot.of(fromSteps.dataSource(), track).entries())
        .containsExactlyElementsOf(entitySchema);
  }
}
