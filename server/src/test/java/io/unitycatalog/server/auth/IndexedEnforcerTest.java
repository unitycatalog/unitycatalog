package io.unitycatalog.server.auth;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.persist.model.Privileges;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.commons.io.IOUtils;
import org.casbin.jcasbin.main.Enforcer;
import org.casbin.jcasbin.model.Model;
import org.junit.jupiter.api.Test;

public class IndexedEnforcerTest {

  private static final List<String> ACTIONS =
      List.of(
          Privileges.OWNER.toString(),
          Privileges.USE_CATALOG.toString(),
          Privileges.USE_SCHEMA.toString(),
          Privileges.SELECT.toString(),
          Privileges.MODIFY.toString());

  private static Model model() throws Exception {
    try (InputStream stream =
        IndexedEnforcerTest.class.getResourceAsStream("/jcasbin_auth_model.conf")) {
      Model model = new Model();
      model.loadModelFromText(IOUtils.toString(stream, StandardCharsets.UTF_8));
      return model;
    }
  }

  /** Decides every request the way evaluating the model's matcher against every rule does. */
  @Test
  void decidesAsTheMatcher() throws Exception {
    Random random = new Random(42);
    // metastore -> catalogs -> schemas -> tables, plus a resource outside the hierarchy.
    List<String> resources = new ArrayList<>(List.of("metastore", "loose"));
    List<List<String>> links = new ArrayList<>();
    for (int c = 0; c < 3; c++) {
      String catalog = "catalog" + c;
      resources.add(catalog);
      links.add(List.of("metastore", catalog));
      for (int s = 0; s < 3; s++) {
        String schema = catalog + ".schema" + s;
        resources.add(schema);
        links.add(List.of(catalog, schema));
        for (int t = 0; t < 3; t++) {
          String table = schema + ".table" + t;
          resources.add(table);
          links.add(List.of(schema, table));
        }
      }
    }
    List<String> principals = List.of("alice", "bob", "carol");
    List<List<String>> rules = new ArrayList<>();
    for (int i = 0; i < 80; i++) {
      rules.add(
          List.of(
              principals.get(random.nextInt(principals.size())),
              resources.get(random.nextInt(resources.size())),
              ACTIONS.get(random.nextInt(ACTIONS.size()))));
    }

    Enforcer matcher = new Enforcer(model());
    IndexedEnforcer indexed = new IndexedEnforcer(model(), null);
    for (Enforcer enforcer : List.of(matcher, indexed)) {
      enforcer.addNamedGroupingPolicies("g2", links);
      enforcer.addPolicies(rules);
    }
    // Unlinking a schema leaves its tables reachable only from it.
    for (Enforcer enforcer : List.of(matcher, indexed)) {
      enforcer.removeNamedGroupingPolicy("g2", "catalog1", "catalog1.schema2");
    }

    int allowed = 0;
    for (String principal : principals) {
      for (String resource : resources) {
        for (String action : ACTIONS) {
          boolean expected = matcher.enforce(principal, resource, action);
          assertThat(indexed.enforce(principal, resource, action))
              .as("%s %s %s", principal, resource, action)
              .isEqualTo(expected);
          allowed += expected ? 1 : 0;
        }
      }
    }
    // The rules allow some requests through the hierarchy and deny others.
    assertThat(allowed).isBetween(50, 400);
  }

  @Test
  void ownerIsNotInheritedFromAParent() throws Exception {
    IndexedEnforcer enforcer = new IndexedEnforcer(model(), null);
    enforcer.addNamedGroupingPolicy("g2", "catalog", "schema");
    enforcer.addPolicy("alice", "catalog", Privileges.OWNER.toString());
    enforcer.addPolicy("alice", "catalog", Privileges.USE_SCHEMA.toString());

    assertThat(enforcer.enforce("alice", "catalog", Privileges.OWNER.toString())).isTrue();
    assertThat(enforcer.enforce("alice", "schema", Privileges.OWNER.toString())).isFalse();
    assertThat(enforcer.enforce("alice", "schema", Privileges.USE_SCHEMA.toString())).isTrue();
    assertThat(enforcer.enforce("bob", "schema", Privileges.USE_SCHEMA.toString())).isFalse();
  }

  /** User grouping rules are not written by the server; with them the matcher decides. */
  @Test
  void evaluatesTheMatcherWhenUsersAreGrouped() throws Exception {
    IndexedEnforcer enforcer = new IndexedEnforcer(model(), null);
    enforcer.addPolicy("readers", "table", Privileges.SELECT.toString());
    enforcer.addGroupingPolicy("readers", "alice");

    assertThat(enforcer.enforce("alice", "table", Privileges.SELECT.toString())).isTrue();
    assertThat(enforcer.enforce("bob", "table", Privileges.SELECT.toString())).isFalse();
  }
}
