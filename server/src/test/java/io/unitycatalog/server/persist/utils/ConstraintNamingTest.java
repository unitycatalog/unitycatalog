package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.hibernate.boot.Metadata;
import org.hibernate.boot.MetadataSources;
import org.hibernate.boot.model.naming.Identifier;
import org.hibernate.boot.model.naming.ImplicitConstraintNameSource;
import org.hibernate.boot.model.naming.ImplicitForeignKeyNameSource;
import org.hibernate.boot.model.naming.ImplicitIndexNameSource;
import org.hibernate.boot.model.naming.ImplicitNamingStrategyJpaCompliantImpl;
import org.hibernate.boot.model.naming.ImplicitUniqueKeyNameSource;
import org.hibernate.boot.model.relational.Namespace;
import org.hibernate.boot.registry.StandardServiceRegistry;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.mapping.Table;
import org.junit.jupiter.api.Test;

/**
 * Hibernate makes up a name for an unnamed unique key, foreign key or index by hashing it with MD5.
 * Cryptographic requirements such as FIPS compliance can rule out MD5, and on a JVM without it the
 * server would not start.
 */
class ConstraintNamingTest {

  private static final Pattern BASELINE_CONSTRAINT = Pattern.compile("constraint ((?:UK|FK)\\w+)");

  /**
   * Fails the build of the metadata as soon as Hibernate would make up a name. Hibernate asks the
   * strategy for every index, named or not; the default one hashes only when no name is given.
   */
  private static final class NoImplicitConstraintNames
      extends ImplicitNamingStrategyJpaCompliantImpl {
    @Override
    public Identifier determineForeignKeyName(ImplicitForeignKeyNameSource source) {
      return userProvided("foreign key", source);
    }

    @Override
    public Identifier determineUniqueKeyName(ImplicitUniqueKeyNameSource source) {
      return userProvided("unique key", source);
    }

    @Override
    public Identifier determineIndexName(ImplicitIndexNameSource source) {
      return userProvided("index", source);
    }

    private static Identifier userProvided(String kind, ImplicitConstraintNameSource source) {
      Identifier name = source.getUserProvidedIdentifier();
      if (name == null || name.getText().isBlank()) {
        throw new IllegalStateException(
            "Unnamed " + kind + " on " + source.getTableName() + source.getColumnNames());
      }
      return name;
    }
  }

  private static Metadata buildMetadata() {
    StandardServiceRegistry registry =
        new StandardServiceRegistryBuilder()
            .applySetting("hibernate.dialect", "org.hibernate.dialect.H2Dialect")
            .applySetting("hibernate.boot.allow_jdbc_metadata_access", "false")
            .build();
    MetadataSources sources = new MetadataSources(registry);
    HibernateConfigurator.ENTITY_CLASSES.forEach(sources::addAnnotatedClass);
    return sources
        .getMetadataBuilder()
        .applyImplicitNamingStrategy(new NoImplicitConstraintNames())
        .build();
  }

  @Test
  void everyConstraintIsNamed() {
    // Building the metadata is the assertion: the naming strategy throws for an unnamed one.
    assertThat(buildMetadata().getEntityBindings()).isNotEmpty();
  }

  @Test
  void constraintNamesMatchTheBaselineMigrations() throws IOException {
    Set<String> mapped = new TreeSet<>();
    for (Namespace namespace : buildMetadata().getDatabase().getNamespaces()) {
      for (Table table : namespace.getTables()) {
        table.getUniqueKeys().values().forEach(key -> mapped.add(key.getName()));
        table.getForeignKeys().values().forEach(key -> mapped.add(key.getName()));
      }
    }
    for (String database : new String[] {"h2", "mysql", "postgresql"}) {
      assertThat(mapped)
          .as("constraint names in %s baseline", database)
          .containsAll(baselineConstraintNames(database));
    }
  }

  private static Set<String> baselineConstraintNames(String database) throws IOException {
    String resource = "db/migration/" + database + "/V1__baseline_0_7.sql";
    try (InputStream in =
        ConstraintNamingTest.class.getClassLoader().getResourceAsStream(resource)) {
      assertThat(in).as(resource).isNotNull();
      Matcher matcher =
          BASELINE_CONSTRAINT.matcher(new String(in.readAllBytes(), StandardCharsets.UTF_8));
      Set<String> names = new TreeSet<>();
      while (matcher.find()) {
        names.add(matcher.group(1));
      }
      assertThat(names).as(resource).hasSize(5);
      return names;
    }
  }
}
