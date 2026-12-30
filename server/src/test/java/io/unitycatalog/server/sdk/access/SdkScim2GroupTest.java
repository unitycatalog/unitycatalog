package io.unitycatalog.server.sdk.access;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.unitycatalog.control.model.User;
import io.unitycatalog.control.model.UserResource;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.GroupRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.GroupMemberDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.security.AdminTokenCommand;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.io.File;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import lombok.SneakyThrows;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests {@code /scim2/Groups}: SCIM group CRUD, filter, PATCH forms and membership rules. */
public class SdkScim2GroupTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String GROUPS_PATH = "/api/1.0/unity-control/scim2/Groups";
  private static final String SCIM_PATH = "/api/1.0/unity-control/scim2";
  private static final String USERS_PATH = "/api/1.0/unity-control/scim2/Users";
  private static final String PATCH_OP = "urn:ietf:params:scim:api:messages:2.0:PatchOp";
  private static final String REGULAR_USER = "group-regular@localhost";
  private static final String OWNER_SCHEMA = "urn:unitycatalog:scim:schemas:extension:2.0:Owner";

  private UserResource alice;
  private UserResource bob;
  private UserResource carol;

  @BeforeEach
  public void setUpUsers() throws Exception {
    alice = createTestUser("alice@localhost", "Alice");
    bob = createTestUser("bob@localhost", "Bob");
    carol = createTestUser("carol@localhost", "Carol");
  }

  @Test
  @SneakyThrows
  public void testCreateAndGetGroup() {
    HttpResponse<String> created =
        send(adminConfig, "POST", GROUPS_PATH, groupBody("data-eng", "okta-1", alice.getId()));
    assertThat(created.statusCode()).isEqualTo(201);
    assertThat(created.headers().firstValue("Content-Type").orElse(""))
        .startsWith("application/scim+json");
    JsonNode group = MAPPER.readTree(created.body());
    assertThat(group.get("displayName").asText()).isEqualTo("data-eng");
    assertThat(group.get("externalId").asText()).isEqualTo("okta-1");
    assertThat(memberIds(group)).containsExactly(alice.getId());

    HttpResponse<String> fetched =
        send(adminConfig, "GET", GROUPS_PATH + "/" + group.get("id").asText(), null);
    assertThat(fetched.statusCode()).isEqualTo(200);
    JsonNode fetchedGroup = MAPPER.readTree(fetched.body());
    assertThat(fetchedGroup.get("id")).isEqualTo(group.get("id"));
    assertThat(fetchedGroup.get("displayName").asText()).isEqualTo("data-eng");
    assertThat(memberIds(fetchedGroup)).containsExactly(alice.getId());
    // The admin owns it, and sees its member in the admin's list.
    JsonNode owner = fetchedGroup.get(OWNER_SCHEMA);
    assertThat(fetchedGroup.get("schemas").toString()).contains(OWNER_SCHEMA);
    assertThat(owner.get("owner").asText()).isEqualTo("admin");
    assertThat(sourceMembers(owner, "adminMembers"))
        .containsExactly(alice.getId() + " alice@localhost");
    assertThat(sourceMembers(owner, "idpMembers")).isEmpty();

    // Without members the group is created empty.
    JsonNode empty = createGroup("empty");
    assertThat(empty.has("members") ? empty.get("members").size() : 0).isZero();
  }

  @Test
  @SneakyThrows
  public void testDuplicateNameIsConflict() {
    createGroup("taken");
    JsonNode other = createGroup("other");
    String otherPath = GROUPS_PATH + "/" + other.get("id").asText();
    String rename = patchBody(op("replace", "displayName", "\"taken\""));

    List<HttpResponse<String>> conflicts =
        List.of(
            send(adminConfig, "POST", GROUPS_PATH, groupBody("taken")),
            send(adminConfig, "PUT", otherPath, groupBody("taken")),
            send(adminConfig, "PATCH", otherPath, rename));

    for (HttpResponse<String> conflict : conflicts) {
      assertThat(conflict.statusCode()).isEqualTo(409);
      JsonNode error = MAPPER.readTree(conflict.body());
      assertThat(error.get("status").asText()).isEqualTo("409");
      assertThat(error.get("scimType").asText()).isEqualTo("uniqueness");
      assertThat(error.get("detail").asText()).contains("Group already exists: taken");
    }
    assertThat(groupNames(list(""))).containsExactly("other", "taken");
  }

  @Test
  @SneakyThrows
  public void testInvalidMembersAreRejectedAndNothingIsApplied() {
    JsonNode other = createGroup("other");
    JsonNode group = createGroup("target", alice.getId());
    String groupPath = GROUPS_PATH + "/" + group.get("id").asText();
    String unknownId = UUID.randomUUID().toString();

    for (String invalid : List.of(unknownId, "not-a-uuid", other.get("id").asText())) {
      // A valid member listed next to the invalid one is not applied either.
      HttpResponse<String> create =
          send(
              adminConfig,
              "POST",
              GROUPS_PATH,
              groupBody("new-" + invalid, null, bob.getId(), invalid));
      HttpResponse<String> put =
          send(adminConfig, "PUT", groupPath, groupBody("renamed", null, bob.getId(), invalid));
      HttpResponse<String> patch =
          send(
              adminConfig,
              "PATCH",
              groupPath,
              patchBody(
                  op("replace", "displayName", "\"renamed\""),
                  op("add", "members", memberValues(bob.getId(), invalid))));

      for (HttpResponse<String> response : List.of(create, put, patch)) {
        assertThat(response.statusCode()).isEqualTo(400);
        JsonNode error = MAPPER.readTree(response.body());
        assertThat(error.get("status").asText()).isEqualTo("400");
        assertThat(error.get("detail").asText()).contains(invalid);
      }
      JsonNode unchanged = get(group.get("id").asText());
      assertThat(unchanged.get("displayName").asText()).isEqualTo("target");
      assertThat(memberIds(unchanged)).containsExactly(alice.getId());
    }
    assertThat(groupNames(list(""))).containsExactly("other", "target");
  }

  @Test
  @SneakyThrows
  public void testUnknownGroupIsNotFound() {
    for (String id : List.of(UUID.randomUUID().toString(), "not-a-uuid")) {
      String path = GROUPS_PATH + "/" + id;
      for (String method : List.of("GET", "PUT", "PATCH", "DELETE")) {
        String body =
            switch (method) {
              case "PUT" -> groupBody("x");
              case "PATCH" -> patchBody(op("replace", "displayName", "\"x\""));
              default -> null;
            };
        HttpResponse<String> response = send(adminConfig, method, path, body);
        assertThat(response.statusCode()).as(method + " " + id).isEqualTo(404);
        JsonNode error = MAPPER.readTree(response.body());
        assertThat(error.get("status").asText()).isEqualTo("404");
        assertThat(error.get("detail").asText()).contains("Group not found: " + id);
      }
    }
  }

  @Test
  @SneakyThrows
  public void testOnlyMetastoreOwnerCanManageGroups() {
    createTestUser(REGULAR_USER, "Regular");
    ServerConfig regular = createTestUserServerConfig(REGULAR_USER);
    String id = createGroup("owned").get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    List<HttpResponse<String>> denied =
        List.of(
            send(regular, "POST", GROUPS_PATH, groupBody("nope")),
            send(regular, "GET", GROUPS_PATH, null),
            send(regular, "GET", path, null),
            send(regular, "PUT", path, groupBody("nope")),
            send(regular, "PATCH", path, patchBody(op("replace", "displayName", "\"nope\""))),
            send(regular, "DELETE", path, null),
            send(regular, "GET", SCIM_PATH + "/ServiceProviderConfig", null),
            send(regular, "GET", SCIM_PATH + "/ResourceTypes", null),
            send(regular, "GET", SCIM_PATH + "/Schemas", null));

    for (HttpResponse<String> response : denied) {
      assertThat(response.statusCode()).isEqualTo(403);
      assertThat(response.body()).contains("\"error_code\":\"PERMISSION_DENIED\"");
    }
    assertThat(groupNames(list(""))).containsExactly("owned");
  }

  @Test
  @SneakyThrows
  public void testListFilterAndPagination() {
    for (String name : List.of("g1", "g2", "g3", "g4", "g5")) {
      createGroup(name, alice.getId());
    }

    JsonNode all = list("");
    assertThat(all.get("totalResults").asInt()).isEqualTo(5);
    assertThat(groupNames(all)).containsExactly("g1", "g2", "g3", "g4", "g5");
    assertThat(memberIds(all.get("Resources").get(0))).containsExactly(alice.getId());

    // totalResults counts every match, not the page.
    JsonNode page = list("?startIndex=2&count=2");
    assertThat(groupNames(page)).containsExactly("g2", "g3");
    assertThat(page.get("totalResults").asInt()).isEqualTo(5);
    assertThat(page.get("startIndex").asInt()).isEqualTo(2);
    assertThat(page.get("itemsPerPage").asInt()).isEqualTo(2);
    assertThat(groupNames(list("?startIndex=5&count=10"))).containsExactly("g5");
    assertThat(groupNames(list("?startIndex=9"))).isEmpty();

    JsonNode filtered = list("?filter=" + encode("displayName eq \"g3\""));
    assertThat(groupNames(filtered)).containsExactly("g3");
    assertThat(filtered.get("totalResults").asInt()).isEqualTo(1);
    JsonNode none = list("?filter=" + encode("displayName eq \"missing\""));
    assertThat(none.get("totalResults").asInt()).isZero();

    HttpResponse<String> badFilter =
        send(adminConfig, "GET", GROUPS_PATH + "?filter=" + encode("displayName eq"), null);
    assertThat(badFilter.statusCode()).isEqualTo(400);
    assertThat(MAPPER.readTree(badFilter.body()).get("status").asText()).isEqualTo("400");

    // A page never holds more than the advertised maximum, however large the requested count.
    for (int i = 0; i < 100; i++) {
      createGroup("h" + i, alice.getId());
    }
    JsonNode capped = list("?count=200");
    assertThat(capped.get("totalResults").asInt()).isEqualTo(105);
    assertThat(capped.get("Resources")).hasSize(100);
  }

  @Test
  @SneakyThrows
  public void testPutReplacesNameExternalIdAndMembers() {
    JsonNode group = createGroup("before", alice.getId(), bob.getId());
    String id = group.get("id").asText();

    HttpResponse<String> put =
        send(
            adminConfig,
            "PUT",
            GROUPS_PATH + "/" + id,
            groupBody("after", "ext-2", bob.getId(), carol.getId()));

    assertThat(put.statusCode()).isEqualTo(200);
    JsonNode replaced = get(id);
    assertThat(replaced.get("displayName").asText()).isEqualTo("after");
    assertThat(replaced.get("externalId").asText()).isEqualTo("ext-2");
    assertThat(memberIds(replaced)).containsExactlyInAnyOrder(bob.getId(), carol.getId());

    // Omitting members and externalId clears them.
    send(adminConfig, "PUT", GROUPS_PATH + "/" + id, groupBody("after"));
    JsonNode cleared = get(id);
    assertThat(cleared.has("externalId")).isFalse();
    assertThat(memberIds(cleared)).isEmpty();
  }

  @Test
  @SneakyThrows
  public void testPatchForms() {
    String id = createGroup("patched", alice.getId()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    // {request ops, expected name, expected members after}
    record Step(String ops, String name, Set<String> members) {}
    List<Step> steps =
        List.of(
            // Okta add: path members, value list. Op names are case-insensitive.
            new Step(
                op("Add", "members", memberValues(bob.getId())),
                "patched",
                Set.of(alice.getId(), bob.getId())),
            // Re-adding a member changes nothing.
            new Step(
                op("add", "members", memberValues(alice.getId(), carol.getId())),
                "patched",
                Set.of(alice.getId(), bob.getId(), carol.getId())),
            // Okta remove: a filter on the member value.
            new Step(
                op("remove", "members[value eq \\\"" + bob.getId() + "\\\"]", null),
                "patched",
                Set.of(alice.getId(), carol.getId())),
            // Removing a non-member changes nothing.
            new Step(
                op("REMOVE", "members[value eq \\\"" + bob.getId() + "\\\"]", null),
                "patched",
                Set.of(alice.getId(), carol.getId())),
            // Entra remove (flag off): path members and the ids to remove as the value. A listed
            // non-member changes nothing.
            new Step(
                op(
                    "Remove",
                    "members",
                    "[{\"$ref\":null,\"value\":\""
                        + carol.getId()
                        + "\"},{\"$ref\":null,\"value\":\""
                        + UUID.randomUUID()
                        + "\"}]"),
                "patched",
                Set.of(alice.getId())),
            new Step(
                op("replace", "members", memberValues(carol.getId())),
                "patched",
                Set.of(carol.getId())),
            // Replace the whole member list.
            new Step(
                op("replace", "members", memberValues(bob.getId(), carol.getId())),
                "patched",
                Set.of(bob.getId(), carol.getId())),
            // Okta rename: replace without a path, the value is {id, displayName}.
            new Step(
                op("replace", null, "{\"id\":\"" + id + "\",\"displayName\":\"renamed\"}"),
                "renamed",
                Set.of(bob.getId(), carol.getId())),
            // Replace by path.
            new Step(
                op("replace", "displayName", "\"renamed-again\""),
                "renamed-again",
                Set.of(bob.getId(), carol.getId())),
            // Replace with no members.
            new Step(op("replace", "members", "[]"), "renamed-again", Set.of()));

    for (Step step : steps) {
      HttpResponse<String> response = send(adminConfig, "PATCH", path, patchBody(step.ops()));
      assertThat(response.statusCode()).as(step.ops()).isEqualTo(200);
      JsonNode returned = MAPPER.readTree(response.body());
      assertThat(returned.get("displayName").asText()).as(step.ops()).isEqualTo(step.name());
      assertThat(memberIds(returned)).as(step.ops()).isEqualTo(step.members());
      assertThat(memberIds(get(id))).as(step.ops()).isEqualTo(step.members());
    }
  }

  @Test
  @SneakyThrows
  public void testRefusedPatchAppliesNothing() {
    String id = createGroup("stable", alice.getId()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    // A supported rename next to an unsupported operation: the whole request is refused.
    HttpResponse<String> response =
        send(
            adminConfig,
            "PATCH",
            path,
            patchBody(
                op("replace", "displayName", "\"changed\""), op("replace", "nickName", "\"x\"")));

    assertThat(response.statusCode()).isEqualTo(501);
    assertThat(MAPPER.readTree(response.body()).get("status").asText()).isEqualTo("501");
    assertThat(get(id).get("displayName").asText()).isEqualTo("stable");

    // A remove with neither a filter nor a value is refused too: it would remove every member.
    HttpResponse<String> removeAll =
        send(adminConfig, "PATCH", path, patchBody(op("remove", "members", null)));
    assertThat(removeAll.statusCode()).isEqualTo(501);
    assertThat(memberIds(get(id))).containsExactly(alice.getId());

    // {operation, status, detail prefix}: each is refused alone and changes nothing.
    String bobFilter = "members[value eq \\\"" + bob.getId() + "\\\"]";
    List<List<Object>> refused =
        List.of(
            // A members value that is not an array would read as no members at all.
            List.of(op("replace", "members", "\"x\""), 400, "members needs an array value."),
            List.of(op("add", "members", "\"x\""), 400, "members needs an array value."),
            List.of(op("replace", "displayName", "{\"a\":1}"), 400, "Invalid PATCH value: "),
            List.of(op("replace", "displayName", "[]"), 400, "Invalid PATCH value: "),
            List.of(op("add", "members", "[{\"value\":{\"a\":1}}]"), 400, "Invalid PATCH value: "),
            List.of(
                op("add", "members", "[\"" + bob.getId() + "\"]"), 400, "Invalid PATCH value: "),
            List.of(op("add", "members", "[null]"), 400, "Member is not an existing user: null"),
            // A remove value that is not a list of members is not a list of ids to remove.
            List.of(op("remove", "members", "\"x\""), 501, "PATCH is not supported for: "),
            List.of(
                op("remove", "members", "[{\"value\":{\"a\":1}}]"), 400, "Invalid PATCH value: "),
            List.of(
                op("add", bobFilter, memberValues(bob.getId())),
                501,
                "PATCH is not supported for: "),
            List.of(
                op("replace", null, "{\"externalId\":\"x\"}"),
                501,
                "PATCH is not supported for: [externalId]"));
    for (List<Object> row : refused) {
      String operation = (String) row.get(0);
      HttpResponse<String> refusal = send(adminConfig, "PATCH", path, patchBody(operation));
      assertThat(refusal.statusCode())
          .as(operation + " -> " + refusal.body())
          .isEqualTo(row.get(1));
      assertThat(MAPPER.readTree(refusal.body()).get("detail").asText())
          .as(operation)
          .startsWith((String) row.get(2))
          .doesNotContain("com.unboundid");
      JsonNode group = get(id);
      assertThat(group.get("displayName").asText()).as(operation).isEqualTo("stable");
      assertThat(group.has("externalId")).as(operation).isFalse();
      assertThat(memberIds(group)).as(operation).containsExactly(alice.getId());
    }
  }

  @Test
  @SneakyThrows
  public void testExcludedAttributesMembers() {
    String id = createGroup("with-members", alice.getId(), bob.getId()).get("id").asText();

    // Entra asks for excludedAttributes=members; the name is not case-sensitive and a list works.
    for (String excluded : List.of("members", "MEMBERS", "displayName,Members", " members ")) {
      String query = "excludedAttributes=" + encode(excluded);
      JsonNode listed = list("?" + query);
      assertThat(groupNames(listed)).as(excluded).containsExactly("with-members");
      assertThat(listed.get("Resources").get(0).has("members")).as(excluded).isFalse();
      assertThat(listed.get("totalResults").asInt()).isEqualTo(1);

      HttpResponse<String> fetched =
          send(adminConfig, "GET", GROUPS_PATH + "/" + id + "?" + query, null);
      assertThat(fetched.statusCode()).isEqualTo(200);
      JsonNode group = MAPPER.readTree(fetched.body());
      assertThat(group.has("members")).as(excluded).isFalse();
      assertThat(group.get("displayName").asText()).isEqualTo("with-members");
    }

    // Unknown attribute names are ignored, and without the parameter members are returned.
    for (String query : List.of("", "?excludedAttributes=nickName", "?excludedAttributes=")) {
      assertThat(memberIds(list(query).get("Resources").get(0)))
          .as(query)
          .containsExactlyInAnyOrder(alice.getId(), bob.getId());
      assertThat(memberIds(get(id))).containsExactlyInAnyOrder(alice.getId(), bob.getId());
    }
    HttpResponse<String> ignored =
        send(adminConfig, "GET", GROUPS_PATH + "/" + id + "?excludedAttributes=nickName", null);
    assertThat(memberIds(MAPPER.readTree(ignored.body())))
        .containsExactlyInAnyOrder(alice.getId(), bob.getId());
  }

  @Test
  @SneakyThrows
  public void testServiceProviderConfig() {
    JsonNode config = discovery("/ServiceProviderConfig");

    assertThat(config.get("schemas").get(0).asText())
        .isEqualTo("urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig");
    assertThat(config.get("patch").get("supported").asBoolean()).isTrue();
    assertThat(config.get("bulk").get("supported").asBoolean()).isFalse();
    assertThat(config.get("filter").get("supported").asBoolean()).isTrue();
    assertThat(config.get("filter").get("maxResults").asInt()).isEqualTo(100);
    assertThat(config.get("changePassword").get("supported").asBoolean()).isFalse();
    assertThat(config.get("sort").get("supported").asBoolean()).isFalse();
    assertThat(config.get("etag").get("supported").asBoolean()).isFalse();
    assertThat(config.get("authenticationSchemes").get(0).get("type").asText())
        .isEqualTo("oauthbearertoken");
  }

  @Test
  @SneakyThrows
  public void testResourceTypes() {
    JsonNode types = discovery("/ResourceTypes");

    assertThat(types.get("totalResults").asInt()).isEqualTo(2);
    Map<String, String> endpoints = new java.util.TreeMap<>();
    for (JsonNode type : types.get("Resources")) {
      endpoints.put(type.get("name").asText(), type.get("endpoint").asText());
      assertThat(type.get("schema").asText())
          .isEqualTo("urn:ietf:params:scim:schemas:core:2.0:" + type.get("name").asText());
    }
    assertThat(endpoints)
        .containsExactly(Map.entry("Group", "/Groups"), Map.entry("User", "/Users"));
    assertThat(discovery("/ResourceTypes/Group").get("endpoint").asText()).isEqualTo("/Groups");
    // Groups carry the Owner extension too.
    JsonNode groupExtensions = discovery("/ResourceTypes/Group").get("schemaExtensions");
    assertThat(groupExtensions).hasSize(1);
    assertThat(groupExtensions.get(0).get("schema").asText())
        .isEqualTo("urn:unitycatalog:scim:schemas:extension:2.0:Owner");
    assertThat(groupExtensions.get(0).get("required").asBoolean()).isFalse();
    // The User type declares the two extensions that the User resources carry.
    JsonNode extensions = discovery("/ResourceTypes/User").get("schemaExtensions");
    assertThat(extensions).hasSize(2);
    Map<String, Boolean> required = new java.util.TreeMap<>();
    extensions.forEach(e -> required.put(e.get("schema").asText(), e.get("required").asBoolean()));
    assertThat(required)
        .containsExactly(
            Map.entry("urn:unitycatalog:scim:schemas:extension:2.0:Owner", false),
            Map.entry("urn:unitycatalog:scim:schemas:extension:2.0:User", false));
  }

  @Test
  @SneakyThrows
  public void testSchemas() {
    JsonNode schemas = discovery("/Schemas");

    assertThat(schemas.get("totalResults").asInt()).isEqualTo(4);
    Map<String, Set<String>> attributes = new java.util.TreeMap<>();
    for (JsonNode schema : schemas.get("Resources")) {
      Set<String> names = new java.util.TreeSet<>();
      schema.get("attributes").forEach(attribute -> names.add(attribute.get("name").asText()));
      attributes.put(schema.get("id").asText(), names);
    }
    assertThat(attributes)
        .containsOnlyKeys(
            "urn:ietf:params:scim:schemas:core:2.0:User",
            "urn:ietf:params:scim:schemas:core:2.0:Group",
            "urn:unitycatalog:scim:schemas:extension:2.0:Owner",
            "urn:unitycatalog:scim:schemas:extension:2.0:User");
    assertThat(attributes.get("urn:ietf:params:scim:schemas:core:2.0:User"))
        .containsExactlyInAnyOrder(
            "userName", "name", "displayName", "emails", "active", "externalId");
    assertThat(attributes.get("urn:ietf:params:scim:schemas:core:2.0:Group"))
        .containsExactlyInAnyOrder("displayName", "members", "externalId");
    assertThat(attributes.get("urn:unitycatalog:scim:schemas:extension:2.0:Owner"))
        .containsExactlyInAnyOrder("owner", "idpMembers", "adminMembers");
    assertThat(attributes.get("urn:unitycatalog:scim:schemas:extension:2.0:User"))
        .containsExactlyInAnyOrder("issuer");
    assertThat(
            discovery("/Schemas/urn:ietf:params:scim:schemas:core:2.0:Group").get("name").asText())
        .isEqualTo("Group");
  }

  @Test
  @SneakyThrows
  public void testDeleteGroupRemovesItAndFreesTheName() {
    String id = createGroup("doomed", alice.getId()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    HttpResponse<String> deleted = send(adminConfig, "DELETE", path, null);

    assertThat(deleted.statusCode()).isEqualTo(204);
    assertThat(send(adminConfig, "GET", path, null).statusCode()).isEqualTo(404);
    // The name is free again.
    assertThat(send(adminConfig, "POST", GROUPS_PATH, groupBody("doomed")).statusCode())
        .isEqualTo(201);
  }

  @Test
  @SneakyThrows
  public void testDeleteGroupClearsItsGrants() {
    String id = createGroup("granted", alice.getId()).get("id").asText();
    UUID groupId = UUID.fromString(id);
    UUID metastoreId =
        new Repositories(
                hibernateConfigurator.getSessionFactory(), new ServerProperties(serverProperties))
            .getMetastoreRepository()
            .getMetastoreId();
    // A grant to the group id, written through another authorizer over the server's store.
    try (JCasbinAuthorizer granting = newAuthorizer()) {
      granting.grantAuthorization(groupId, metastoreId, Privileges.CREATE_CATALOG);
    }
    try (JCasbinAuthorizer before = newAuthorizer()) {
      assertThat(before.listAuthorizations(groupId, metastoreId))
          .containsExactly(Privileges.CREATE_CATALOG);
    }

    assertThat(send(adminConfig, "DELETE", GROUPS_PATH + "/" + id, null).statusCode())
        .isEqualTo(204);

    try (JCasbinAuthorizer after = newAuthorizer()) {
      assertThat(after.listAuthorizations(groupId, metastoreId)).isEmpty();
    }
    assertThat(send(adminConfig, "GET", GROUPS_PATH + "/" + id, null).statusCode()).isEqualTo(404);
  }

  /**
   * A user deleted at the same time as it is added to a group must not stay a member. The delete
   * here removes the memberships and then the user row (as the hard delete of a user will), and is
   * held uncommitted while the add arrives. The add has to wait for it and then find no user.
   */
  @Test
  @SneakyThrows
  public void testAddRacingAUserDeleteLeavesNoMembership() {
    String userId = createTestUser("race-del@localhost", "RaceDel").getId();
    String id = createGroup("race-del").get("id").asText();
    UUID uid = UUID.fromString(userId);
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (Session deleting = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction tx = deleting.beginTransaction();
      deleting
          .createMutationQuery("DELETE FROM GroupMemberDAO WHERE userId = :userId")
          .setParameter("userId", uid)
          .executeUpdate();
      deleting
          .createMutationQuery("DELETE FROM UserDAO WHERE id = :userId")
          .setParameter("userId", uid)
          .executeUpdate();
      Future<HttpResponse<String>> add =
          pool.submit(
              () ->
                  send(
                      adminConfig,
                      "PATCH",
                      GROUPS_PATH + "/" + id,
                      patchBody(op("add", "members", memberValues(userId)))));
      // Without the lock the add finishes at once, before the delete commits; with it, the add
      // is blocked on the delete until this waits it out. Held no longer than needed, as H2 gives
      // up on a lock it waits for too long.
      awaitWaitingOrDone(add, 1);
      tx.commit();

      HttpResponse<String> response = add.get(30, TimeUnit.SECONDS);
      assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
      assertThat(MAPPER.readTree(response.body()).get("detail").asText())
          .contains("Member is not an existing user: " + userId);
    } finally {
      pool.shutdownNow();
    }
    assertThat(memberIds(get(id))).isEmpty();
  }

  /**
   * A user delete racing an add of that user to a group must not deadlock with it. A reader locks
   * the group's memberships, so on MySQL the add waits there after reading the user row, and the
   * delete arrives meanwhile. The delete writes the user row first, so it waits for the add;
   * dropping the memberships first would deadlock the two.
   */
  @Test
  @SneakyThrows
  public void testUserDeleteRacingAnAddDoesNotDeadlock() {
    String userId = createTestUser("race-disable@localhost", "RaceDisable").getId();
    createGroup("race-disable-other", userId);
    String id = createGroup("race-disable").get("id").asText();
    UserRepository userRepository =
        new UserRepository(null, hibernateConfigurator.getSessionFactory());
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try (Session reading = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction tx = reading.beginTransaction();
      reading
          .createSelectionQuery(
              "FROM GroupMemberDAO WHERE groupId = :groupId", GroupMemberDAO.class)
          .setParameter("groupId", UUID.fromString(id))
          .setHibernateLockMode(LockMode.PESSIMISTIC_WRITE)
          .list();
      Future<HttpResponse<String>> add =
          pool.submit(
              () ->
                  send(
                      adminConfig,
                      "PATCH",
                      GROUPS_PATH + "/" + id,
                      patchBody(op("add", "members", memberValues(userId)))));
      // The delete starts once the add waits for the lock, and the lock is released once the
      // delete waits for the add.
      awaitWaitingOrDone(add, 1);
      Future<?> delete = pool.submit(() -> userRepository.deleteUser(userId));
      awaitWaitingOrDone(delete, 2);
      tx.commit();

      HttpResponse<String> response = add.get(30, TimeUnit.SECONDS);
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      delete.get(30, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }
    assertThat(userRepository.getUser(userId).getState()).isEqualTo(User.StateEnum.DISABLED);
    assertThat(memberIds(get(id))).isEmpty();
  }

  /**
   * Okta pushes one group, in the order and with the bodies of its SCIM 2.0 guide: look the group
   * up by name, create it, add members (with display names), add and remove members in one request,
   * rename it (a replace without a path), remove a member, delete it. Okta takes a 200 or a 204 for
   * each PATCH.
   */
  @Test
  @SneakyThrows
  public void testOktaGroupPushJourney() {
    String groupSchema = "urn:ietf:params:scim:schemas:core:2.0:Group";
    String lookupQuery =
        "?filter=" + encode("displayName eq \"Test SCIMv2\"") + "&startIndex=1&count=100";

    // Okta looks for the group first: there is none.
    JsonNode none = list(lookupQuery);
    assertThat(none.get("totalResults").asInt()).isZero();
    assertThat(groupNames(none)).isEmpty();

    // Create the group, with no members.
    HttpResponse<String> created =
        send(
            adminConfig,
            "POST",
            GROUPS_PATH,
            "{\"schemas\":[\""
                + groupSchema
                + "\"],\"displayName\":\"Test SCIMv2\",\"members\":[]}");
    assertThat(created.statusCode()).isEqualTo(201);
    JsonNode group = MAPPER.readTree(created.body());
    String id = group.get("id").asText();
    assertThat(group.get("displayName").asText()).isEqualTo("Test SCIMv2");
    assertThat(memberIds(group)).isEmpty();
    assertThat(group.get("meta").get("resourceType").asText()).isEqualTo("Group");
    assertThat(groupNames(list(lookupQuery))).containsExactly("Test SCIMv2");

    // Add two members.
    patchOkta(
        id,
        op(
            "add",
            "members",
            "[{\"value\":\""
                + alice.getId()
                + "\",\"display\":\"alice@localhost\"},"
                + "{\"value\":\""
                + bob.getId()
                + "\",\"display\":\"bob@localhost\"}]"));
    assertThat(memberIds(get(id))).containsExactlyInAnyOrder(alice.getId(), bob.getId());

    // Add and remove members in one request.
    patchOkta(
        id,
        op(
            "add",
            "members",
            "[{\"value\":\"" + carol.getId() + "\",\"display\":\"carol@localhost\"}]"),
        op("remove", "members[value eq \\\"" + alice.getId() + "\\\"]", null));
    assertThat(memberIds(get(id))).containsExactlyInAnyOrder(bob.getId(), carol.getId());

    // Rename.
    patchOkta(
        id, op("replace", null, "{\"id\":\"" + id + "\",\"displayName\":\"Test SCIMv2 renamed\"}"));
    JsonNode renamed = get(id);
    assertThat(renamed.get("displayName").asText()).isEqualTo("Test SCIMv2 renamed");
    assertThat(memberIds(renamed)).containsExactlyInAnyOrder(bob.getId(), carol.getId());
    assertThat(list(lookupQuery).get("totalResults").asInt()).isZero();

    // Remove one member.
    patchOkta(id, op("remove", "members[value eq \\\"" + bob.getId() + "\\\"]", null));
    assertThat(memberIds(get(id))).containsExactly(carol.getId());

    // Unlink and delete the group.
    assertThat(send(adminConfig, "DELETE", GROUPS_PATH + "/" + id, null).statusCode())
        .isEqualTo(204);
    assertThat(send(adminConfig, "GET", GROUPS_PATH + "/" + id, null).statusCode()).isEqualTo(404);
    assertThat(groupNames(list(""))).isEmpty();
    // The users stay.
    for (UserResource user : List.of(alice, bob, carol)) {
      assertThat(send(adminConfig, "GET", USERS_PATH + "/" + user.getId(), null).statusCode())
          .isEqualTo(200);
    }
  }

  /** Sends an Okta PATCH; Okta accepts a 200 or a 204. */
  @SneakyThrows
  private void patchOkta(String groupId, String... ops) {
    HttpResponse<String> response =
        send(adminConfig, "PATCH", GROUPS_PATH + "/" + groupId, patchBody(ops));
    assertThat(response.statusCode()).as(response.body()).isIn(200, 204);
  }

  /**
   * Waits until {@code request} is done or the database reports at least {@code blocked} sessions
   * waiting for a lock. A request that finds nothing to wait for, as on H2 and PostgreSQL where the
   * reader locks no row of a group without members, is done before it is seen waiting.
   */
  @SneakyThrows
  private void awaitWaitingOrDone(Future<?> request, int blocked) {
    String sql =
        switch (SupportedDatabase.selected()) {
          case H2 ->
              "SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS WHERE BLOCKER_ID IS NOT NULL";
          case POSTGRES_18 ->
              "SELECT COUNT(*) FROM pg_stat_activity"
                  + " WHERE datname = current_database() AND wait_event_type = 'Lock'";
          case MYSQL_8 ->
              "SELECT COUNT(DISTINCT REQUESTING_ENGINE_TRANSACTION_ID)"
                  + " FROM performance_schema.data_lock_waits";
        };
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      if (request.isDone()) {
        return;
      }
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        if (((Number) session.createNativeQuery(sql, Object.class).getSingleResult()).intValue()
            >= blocked) {
          return;
        }
      }
      Thread.sleep(10);
    }
    fail("The request is neither done nor waiting for a lock after 10s");
  }

  /** An authorizer over the same store as the server's. */
  private JCasbinAuthorizer newAuthorizer() throws Exception {
    return new JCasbinAuthorizer(hibernateConfigurator, new ServerProperties(serverProperties));
  }

  @Test
  @SneakyThrows
  public void testUserDeleteDropsMembershipsButDeactivateKeepsThem() {
    String id = createGroup("members", alice.getId(), bob.getId()).get("id").asText();

    String deactivate =
        "{\"schemas\":[\""
            + PATCH_OP
            + "\"],\"Operations\":[{\"op\":\"replace\","
            + "\"value\":{\"active\":false}}]}";
    HttpResponse<String> deactivated =
        send(adminConfig, "PATCH", USERS_PATH + "/" + alice.getId(), deactivate);
    assertThat(deactivated.statusCode()).isEqualTo(200);
    assertThat(memberIds(get(id))).containsExactlyInAnyOrder(alice.getId(), bob.getId());

    HttpResponse<String> deleted =
        send(adminConfig, "DELETE", USERS_PATH + "/" + alice.getId(), null);
    assertThat(deleted.statusCode()).isEqualTo(200);
    assertThat(memberIds(get(id))).containsExactly(bob.getId());
  }

  @Test
  @SneakyThrows
  public void testOverlongNamesAreRejected() {
    String id = createGroup("short").get("id").asText();
    String path = GROUPS_PATH + "/" + id;
    String tooLong = "x".repeat(256);

    // {response, the attribute the message must name}
    List<Map.Entry<HttpResponse<String>, String>> responses =
        List.of(
            Map.entry(send(adminConfig, "POST", GROUPS_PATH, groupBody(tooLong)), "displayName"),
            Map.entry(
                send(adminConfig, "POST", GROUPS_PATH, groupBody("ext", tooLong)), "externalId"),
            Map.entry(send(adminConfig, "PUT", path, groupBody(tooLong)), "displayName"),
            Map.entry(send(adminConfig, "PUT", path, groupBody("ext", tooLong)), "externalId"),
            Map.entry(
                send(
                    adminConfig,
                    "PATCH",
                    path,
                    patchBody(op("replace", "displayName", "\"" + tooLong + "\""))),
                "displayName"),
            Map.entry(
                send(
                    adminConfig,
                    "PATCH",
                    path,
                    patchBody(op("replace", null, "{\"displayName\":\"" + tooLong + "\"}"))),
                "displayName"));

    for (Map.Entry<HttpResponse<String>, String> response : responses) {
      assertThat(response.getKey().statusCode()).as(response.getValue()).isEqualTo(400);
      JsonNode error = MAPPER.readTree(response.getKey().body());
      assertThat(error.get("detail").asText())
          .isEqualTo(response.getValue() + " is longer than 255 characters.");
    }
    // The longest value is accepted.
    assertThat(
            send(adminConfig, "POST", GROUPS_PATH, groupBody("y".repeat(255), "e".repeat(255)))
                .statusCode())
        .isEqualTo(201);
    assertThat(groupNames(list(""))).hasSize(2).contains("short");
  }

  @Test
  @SneakyThrows
  public void testMissingOrBlankDisplayNameIsRejected() {
    String id = createGroup("named", alice.getId()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    // {form, response}: a missing or blank displayName is refused by POST, PUT and PATCH alike.
    List<Map.Entry<String, HttpResponse<String>>> responses =
        List.of(
            Map.entry("POST without", send(adminConfig, "POST", GROUPS_PATH, "{}")),
            Map.entry("POST blank", send(adminConfig, "POST", GROUPS_PATH, groupBody("  "))),
            Map.entry("PUT without", send(adminConfig, "PUT", path, "{}")),
            Map.entry("PUT blank", send(adminConfig, "PUT", path, groupBody(""))),
            Map.entry(
                "PATCH blank",
                send(adminConfig, "PATCH", path, patchBody(op("replace", "displayName", "\"\"")))),
            Map.entry(
                "PATCH without",
                send(
                    adminConfig, "PATCH", path, patchBody(op("replace", null, "{\"id\":\"x\"}")))));

    for (Map.Entry<String, HttpResponse<String>> response : responses) {
      assertThat(response.getValue().statusCode())
          .as(response.getKey() + ": " + response.getValue().body())
          .isEqualTo(400);
      assertThat(MAPPER.readTree(response.getValue().body()).get("detail").asText())
          .as(response.getKey())
          .isEqualTo("displayName is required.");
    }
    JsonNode group = get(id);
    assertThat(group.get("displayName").asText()).isEqualTo("named");
    assertThat(memberIds(group)).containsExactly(alice.getId());
    assertThat(groupNames(list(""))).containsExactly("named");

    // The API spec declares what the server enforces.
    JsonNode groupSchema =
        new ObjectMapper(new YAMLFactory())
            .readTree(new File("../api/control.yaml"))
            .at("/components/schemas/GroupResource");
    assertThat(groupSchema.path("required").toString()).contains("displayName");
  }

  @Test
  @SneakyThrows
  public void testPatchWithoutOperationsIsRejected() {
    String id = createGroup("patched", alice.getId()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    HttpResponse<String> empty = send(adminConfig, "PATCH", path, patchBody());
    assertThat(empty.statusCode()).as(empty.body()).isEqualTo(400);
    JsonNode error = MAPPER.readTree(empty.body());
    assertThat(error.get("status").asText()).isEqualTo("400");
    assertThat(error.get("detail").asText()).isEqualTo("PATCH has no operations.");

    JsonNode group = get(id);
    assertThat(group.get("displayName").asText()).isEqualTo("patched");
    assertThat(memberIds(group)).containsExactly(alice.getId());
  }

  @Test
  @SneakyThrows
  public void testPatchNamesAndIdsAreCaseInsensitive() {
    String id = createGroup("insensitive", alice.getId(), bob.getId()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    // {ops, expected name, expected members}: attribute names are case-insensitive (RFC 7643, 2.1)
    // and so is the id in a member filter.
    record Step(String ops, String name, Set<String> members) {}
    List<Step> steps =
        List.of(
            new Step(
                op("add", "Members", memberValues(carol.getId())),
                "insensitive",
                Set.of(alice.getId(), bob.getId(), carol.getId())),
            new Step(
                op("replace", "DisplayName", "\"renamed\""),
                "renamed",
                Set.of(alice.getId(), bob.getId(), carol.getId())),
            new Step(
                op("replace", null, "{\"ID\":\"" + id + "\",\"DisplayName\":\"renamed-2\"}"),
                "renamed-2",
                Set.of(alice.getId(), bob.getId(), carol.getId())),
            new Step(
                op("remove", "members[value eq \\\"" + bob.getId().toUpperCase() + "\\\"]", null),
                "renamed-2",
                Set.of(alice.getId(), carol.getId())),
            new Step(
                op("remove", "MEMBERS[Value eq \\\"" + carol.getId() + "\\\"]", null),
                "renamed-2",
                Set.of(alice.getId())));

    for (Step step : steps) {
      HttpResponse<String> response = send(adminConfig, "PATCH", path, patchBody(step.ops()));
      assertThat(response.statusCode()).as(step.ops()).isEqualTo(200);
      JsonNode returned = MAPPER.readTree(response.body());
      assertThat(returned.get("displayName").asText()).as(step.ops()).isEqualTo(step.name());
      assertThat(memberIds(returned)).as(step.ops()).isEqualTo(step.members());
    }
  }

  @Test
  @SneakyThrows
  public void testConcurrentPatchesLoseNoMember() {
    int threads = 8;
    List<String> users = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      users.add(createTestUser("racer-" + i + "@localhost", "Racer" + i).getId());
    }
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int round = 0; round < 5; round++) {
        String id = createGroup("concurrent-" + round).get("id").asText();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> responses = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
          // Every request adds the shared member and one of its own.
          String body = patchBody(op("add", "members", memberValues(alice.getId(), users.get(i))));
          responses.add(
              pool.submit(
                  () -> {
                    start.await();
                    return send(adminConfig, "PATCH", GROUPS_PATH + "/" + id, body);
                  }));
        }
        start.countDown();
        for (Future<HttpResponse<String>> response : responses) {
          assertThat(response.get().statusCode()).as(response.get().body()).isEqualTo(200);
        }
        Set<String> expected = new HashSet<>(users);
        expected.add(alice.getId());
        assertThat(memberIds(get(id))).as("round " + round).isEqualTo(expected);
      }
    } finally {
      pool.shutdownNow();
    }
  }

  /**
   * An IdP sees and changes only the groups it created: another IdP's group is not found for it,
   * whatever the method, and a name taken on the other side is a conflict.
   */
  @Test
  @SneakyThrows
  public void testIdpSeesAndChangesOnlyItsOwnGroups() {
    ServerConfig okta = scimTokenConfig("okta-scim@localhost", "okta");
    ServerConfig entra = scimTokenConfig("entra-scim@localhost", "entra");
    createGroup("admin-eng");
    String oktaUser = createUserAs(okta, "okta-user@localhost");
    HttpResponse<String> created =
        send(okta, "POST", GROUPS_PATH, groupBody("okta-eng", null, oktaUser));
    assertThat(created.statusCode()).as(created.body()).isEqualTo(201);
    JsonNode oktaGroup = MAPPER.readTree(created.body());
    String id = oktaGroup.get("id").asText();
    // The IdP's view: its owner, but not the admin's two member lists.
    assertThat(oktaGroup.get(OWNER_SCHEMA).get("owner").asText()).isEqualTo("okta");
    assertThat(oktaGroup.get(OWNER_SCHEMA).has("adminMembers")).isFalse();
    assertThat(oktaGroup.get(OWNER_SCHEMA).has("idpMembers")).isFalse();

    assertThat(groupNames(listAs(okta, ""))).containsExactly("okta-eng");
    assertThat(listAs(entra, "").get("totalResults").asInt()).isZero();
    assertThat(groupNames(list(""))).containsExactly("admin-eng", "okta-eng");
    assertThat(get(id).get(OWNER_SCHEMA).get("owner").asText()).isEqualTo("okta");

    String notFound = "Group not found: " + id;
    for (HttpResponse<String> response :
        List.of(
            send(entra, "GET", GROUPS_PATH + "/" + id, null),
            send(entra, "PUT", GROUPS_PATH + "/" + id, groupBody("taken-over")),
            send(entra, "PATCH", GROUPS_PATH + "/" + id, patchBody(op("add", "members", "[]"))),
            send(entra, "DELETE", GROUPS_PATH + "/" + id, null))) {
      assertThat(response.statusCode()).as(response.body()).isEqualTo(404);
      assertThat(MAPPER.readTree(response.body()).get("detail").asText()).isEqualTo(notFound);
    }
    String adminGroupId = groupIds(list("")).get(0);
    assertThat(send(okta, "GET", GROUPS_PATH + "/" + adminGroupId, null).statusCode())
        .isEqualTo(404);

    // Names stay unique across the admin and every IdP.
    for (Map.Entry<ServerConfig, String> clash :
        Map.of(okta, "admin-eng", adminConfig, "okta-eng").entrySet()) {
      HttpResponse<String> response =
          send(clash.getKey(), "POST", GROUPS_PATH, groupBody(clash.getValue()));
      assertThat(response.statusCode()).as(clash.getValue()).isEqualTo(409);
    }
    assertThat(memberIds(get(id))).containsExactly(oktaUser);
  }

  /**
   * On an IdP's group the admin changes only its own member list: the IdP's push leaves it, and the
   * admin can't rename, replace or delete the group.
   */
  @Test
  @SneakyThrows
  public void testAdminChangesOnlyItsOwnListOfAnIdpGroup() {
    ServerConfig okta = scimTokenConfig("okta-scim@localhost", "okta");
    // Users Okta created: Okta can name only its own users as members.
    String a = createUserAs(okta, "oa@localhost");
    String b = createUserAs(okta, "ob@localhost");
    String c = createUserAs(okta, "oc@localhost");
    HttpResponse<String> created = send(okta, "POST", GROUPS_PATH, groupBody("okta-eng", null, a));
    String id = MAPPER.readTree(created.body()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;

    // The admin adds b and a: a is then in both lists.
    assertThat(
            send(adminConfig, "PATCH", path, patchBody(op("add", "members", memberValues(b, a))))
                .statusCode())
        .isEqualTo(200);
    JsonNode both = get(id);
    assertThat(memberIds(both)).containsExactlyInAnyOrder(a, b);
    assertThat(sourceMembers(both.get(OWNER_SCHEMA), "idpMembers"))
        .containsExactly(a + " oa@localhost");
    assertThat(sourceMembers(both.get(OWNER_SCHEMA), "adminMembers"))
        .containsExactlyInAnyOrder(a + " oa@localhost", b + " ob@localhost");
    // The IdP sees only its own list.
    assertThat(memberIds(getAs(okta, id))).containsExactly(a);

    // The IdP replaces its list, with PUT and with PATCH; the admin's list stays.
    assertThat(send(okta, "PUT", path, groupBody("okta-eng", null, c)).statusCode()).isEqualTo(200);
    assertThat(memberIds(getAs(okta, id))).containsExactly(c);
    assertThat(memberIds(get(id))).containsExactlyInAnyOrder(a, b, c);
    send(okta, "PATCH", path, patchBody(op("replace", "members", memberValues(b))));
    send(okta, "PATCH", path, patchBody(op("remove", "members[value eq \\\"" + a + "\\\"]", null)));
    assertThat(memberIds(getAs(okta, id))).containsExactly(b);
    assertThat(sourceMembers(get(id).get(OWNER_SCHEMA), "adminMembers"))
        .containsExactlyInAnyOrder(a + " oa@localhost", b + " ob@localhost");

    // The admin's remove acts on the admin's list only.
    HttpResponse<String> removed =
        send(
            adminConfig,
            "PATCH",
            path,
            patchBody(op("remove", "members[value eq \\\"" + b + "\\\"]", null)));
    assertThat(removed.statusCode()).as(removed.body()).isEqualTo(200);
    // b stays a member through the IdP's list, so only the admin's own list shows the remove.
    assertThat(sourceMembers(get(id).get(OWNER_SCHEMA), "adminMembers"))
        .containsExactly(a + " oa@localhost");
    assertThat(memberIds(get(id))).containsExactlyInAnyOrder(a, b);
    // The same remove again, as a client retries one whose answer was lost, changes nothing.
    HttpResponse<String> retried =
        send(
            adminConfig,
            "PATCH",
            path,
            patchBody(op("remove", "members[value eq \\\"" + b + "\\\"]", null)));
    assertThat(retried.statusCode()).as(retried.body()).isEqualTo(200);
    assertThat(sourceMembers(get(id).get(OWNER_SCHEMA), "adminMembers"))
        .containsExactly(a + " oa@localhost");
    // A list naming a member of both lists twice removes it from the admin's list once.
    send(adminConfig, "PATCH", path, patchBody(op("add", "members", memberValues(b))));
    HttpResponse<String> twice =
        send(
            adminConfig,
            "PATCH",
            path,
            patchBody(
                op("remove", "members", "[{\"value\":\"" + b + "\"},{\"value\":\"" + b + "\"}]")));
    assertThat(twice.statusCode()).as(twice.body()).isEqualTo(200);
    assertThat(sourceMembers(get(id).get(OWNER_SCHEMA), "adminMembers"))
        .containsExactly(a + " oa@localhost");
    send(
        adminConfig,
        "PATCH",
        path,
        patchBody(op("remove", "members[value eq \\\"" + a + "\\\"]", null)));
    assertThat(memberIds(get(id))).containsExactly(b);
    assertThat(sourceMembers(get(id).get(OWNER_SCHEMA), "adminMembers")).isEmpty();

    // The admin can't replace, rename or delete the IdP's group.
    String managed = "Group okta-eng is managed by identity provider okta";
    for (HttpResponse<String> response :
        List.of(
            send(adminConfig, "PUT", path, groupBody("okta-eng", null, b)),
            send(
                adminConfig,
                "PATCH",
                path,
                patchBody(
                    op("add", "members", memberValues(c)),
                    op("replace", "displayName", "\"renamed\""))),
            send(
                adminConfig,
                "PATCH",
                path,
                patchBody(op("replace", null, "{\"id\":\"" + id + "\",\"displayName\":\"x\"}"))),
            send(adminConfig, "DELETE", path, null))) {
      assertThat(response.statusCode()).as(response.body()).isEqualTo(403);
      assertThat(MAPPER.readTree(response.body()).get("detail").asText()).isEqualTo(managed);
    }
    JsonNode unchanged = get(id);
    assertThat(unchanged.get("displayName").asText()).isEqualTo("okta-eng");
    assertThat(memberIds(unchanged)).containsExactly(b);

    // The admin reads the members of both lists as one, so it can't tell whose list an id it read
    // belongs to. It can't replace the members, and so can't keep b by writing back what it read:
    // the IdP removing b still removes b. Removing b, which only the IdP added, changes nothing.
    HttpResponse<String> refused =
        send(adminConfig, "PATCH", path, patchBody(op("replace", "members", memberValues(b))));
    assertThat(refused.statusCode()).as(refused.body()).isEqualTo(400);
    HttpResponse<String> noop =
        send(
            adminConfig,
            "PATCH",
            path,
            patchBody(op("remove", "members[value eq \\\"" + b + "\\\"]", null)));
    assertThat(noop.statusCode()).as(noop.body()).isEqualTo(200);
    assertThat(sourceMembers(get(id).get(OWNER_SCHEMA), "adminMembers")).isEmpty();
    assertThat(send(okta, "PUT", path, groupBody("okta-eng", null)).statusCode()).isEqualTo(200);
    assertThat(memberIds(get(id))).isEmpty();

    // The IdP deletes its group, with the admin's rows.
    assertThat(send(okta, "DELETE", path, null).statusCode()).isEqualTo(204);
    assertThat(send(adminConfig, "GET", path, null).statusCode()).isEqualTo(404);
  }

  /**
   * An IdP names as members only the users it created: another owner's user is not an existing user
   * for it, on create, PUT and PATCH, and nothing changes. The admin can name any user.
   */
  @Test
  @SneakyThrows
  public void testIdpCanNameOnlyItsOwnUsersAsMembers() {
    ServerConfig okta = scimTokenConfig("okta-scim@localhost", "okta");
    ServerConfig entra = scimTokenConfig("entra-scim@localhost", "entra");
    String oktaUser = createUserAs(okta, "okta-user@localhost");
    String entraUser = createUserAs(entra, "entra-user@localhost");

    for (String other : List.of(alice.getId(), entraUser)) {
      HttpResponse<String> response =
          send(okta, "POST", GROUPS_PATH, groupBody("okta-eng", null, oktaUser, other));
      assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
      assertThat(MAPPER.readTree(response.body()).get("detail").asText())
          .isEqualTo("Member is not an existing user: " + other);
    }
    assertThat(groupNames(list(""))).isEmpty();

    HttpResponse<String> created =
        send(okta, "POST", GROUPS_PATH, groupBody("okta-eng", null, oktaUser));
    assertThat(created.statusCode()).as(created.body()).isEqualTo(201);
    String id = MAPPER.readTree(created.body()).get("id").asText();
    String path = GROUPS_PATH + "/" + id;
    assertOktaCannotNameAsMembers(okta, path, oktaUser, List.of(alice.getId(), entraUser));
    assertThat(memberIds(get(id))).containsExactly(oktaUser);

    // The admin can name any user, in its own list.
    assertThat(
            send(
                    adminConfig,
                    "PATCH",
                    path,
                    patchBody(op("add", "members", memberValues(alice.getId(), entraUser))))
                .statusCode())
        .isEqualTo(200);
    assertThat(memberIds(get(id))).containsExactlyInAnyOrder(oktaUser, alice.getId(), entraUser);
    // The users are now members through the admin's list, but still not Okta's to name.
    assertOktaCannotNameAsMembers(okta, path, oktaUser, List.of(alice.getId(), entraUser));
    assertThat(memberIds(getAs(okta, id))).containsExactly(oktaUser);
    // Okta's PUT of its own list is not blocked by the admin's members.
    assertThat(send(okta, "PUT", path, groupBody("okta-eng", null, oktaUser)).statusCode())
        .isEqualTo(200);
  }

  /** Okta's PUT, PATCH add and PATCH replace each name an {@code other} user, and each is a 400. */
  @SneakyThrows
  private void assertOktaCannotNameAsMembers(
      ServerConfig okta, String path, String oktaUser, List<String> others) {
    for (String other : others) {
      for (HttpResponse<String> response :
          List.of(
              send(okta, "PUT", path, groupBody("okta-eng", null, oktaUser, other)),
              send(okta, "PATCH", path, patchBody(op("add", "members", memberValues(other)))),
              send(
                  okta, "PATCH", path, patchBody(op("replace", "members", memberValues(other)))))) {
        assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
        assertThat(MAPPER.readTree(response.body()).get("detail").asText())
            .isEqualTo("Member is not an existing user: " + other);
      }
    }
  }

  /**
   * An IdP matches the owner of a member exactly: "Okta" can't name the users of "okta", nor
   * "ADMIN" the admin's, even where the database compares text case-insensitively.
   */
  @Test
  @SneakyThrows
  public void testIdpNamesMembersByExactOwnerOnAnyCollation() {
    // MySQL's default collation ignores case and accents; the test database's doesn't.
    boolean isMySql = testDatabase.jdbcUrl().startsWith("jdbc:mysql");
    if (isMySql) {
      alterOwnerCollation("utf8mb4_0900_ai_ci");
    }
    try {
      String oktaUser = createUserAs(scimTokenConfig("okta-scim@localhost", "okta"), "o@localhost");
      ServerConfig oktaUpper = scimTokenConfig("okta-upper-scim@localhost", "Okta");
      ServerConfig adminUpper = scimTokenConfig("admin-upper-scim@localhost", "ADMIN");

      for (var request :
          List.of(Map.entry(oktaUpper, oktaUser), Map.entry(adminUpper, alice.getId()))) {
        HttpResponse<String> response =
            send(
                request.getKey(),
                "POST",
                GROUPS_PATH,
                groupBody("collation-group", null, request.getValue()));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
        assertThat(MAPPER.readTree(response.body()).get("detail").asText())
            .isEqualTo("Member is not an existing user: " + request.getValue());
      }
      assertThat(groupNames(list(""))).isEmpty();
    } finally {
      if (isMySql) {
        alterOwnerCollation("utf8mb4_0900_bin");
      }
    }
  }

  private void alterOwnerCollation(String collation) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction transaction = session.beginTransaction();
      session
          .createNativeMutationQuery(
              "ALTER TABLE uc_users MODIFY owner varchar(255) NOT NULL COLLATE " + collation)
          .executeUpdate();
      transaction.commit();
    }
  }

  /** Creates a user with {@code config}'s token and returns its id. */
  private String createUserAs(ServerConfig config, String email) throws Exception {
    HttpResponse<String> response =
        send(
            config,
            "POST",
            USERS_PATH,
            "{\"displayName\":\""
                + email
                + "\",\"emails\":[{\"value\":\""
                + email
                + "\",\"primary\":true}]}");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
    return MAPPER.readTree(response.body()).get("id").asText();
  }

  /** A config with the SCIM token of a new IdP principal {@code email} for {@code idp}. */
  private ServerConfig scimTokenConfig(String email, String idp) throws Exception {
    createTestUser(email);
    String token =
        AdminTokenCommand.createScimToken(
            new String[] {"--scim-principal", email, "--idp", idp, "--lifetime", "P1D"},
            securityContext.getAlgorithm(),
            new UserRepository(null, hibernateConfigurator.getSessionFactory()));
    return new ServerConfig(serverConfig.getServerUrl(), token);
  }

  private JsonNode getAs(ServerConfig config, String id) throws Exception {
    HttpResponse<String> response = send(config, "GET", GROUPS_PATH + "/" + id, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readTree(response.body());
  }

  private JsonNode listAs(ServerConfig config, String query) throws Exception {
    HttpResponse<String> response = send(config, "GET", GROUPS_PATH + query, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readTree(response.body());
  }

  /** The "value display" pairs of one of the owner extension's member lists. */
  private static List<String> sourceMembers(JsonNode ownerExtension, String list) {
    return StreamSupport.stream(ownerExtension.get(list).spliterator(), false)
        .map(member -> member.get("value").asText() + " " + member.get("display").asText())
        .toList();
  }

  private static List<String> groupIds(JsonNode list) {
    return StreamSupport.stream(list.get("Resources").spliterator(), false)
        .map(group -> group.get("id").asText())
        .toList();
  }

  private HttpResponse<String> send(ServerConfig config, String method, String path, String body)
      throws Exception {
    return TestUtils.sendRaw(config, method, path, Optional.ofNullable(body));
  }

  private JsonNode createGroup(String name, String... memberIds) throws Exception {
    HttpResponse<String> response =
        send(adminConfig, "POST", GROUPS_PATH, groupBody(name, null, memberIds));
    assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
    return MAPPER.readTree(response.body());
  }

  private JsonNode get(String id) throws Exception {
    HttpResponse<String> response = send(adminConfig, "GET", GROUPS_PATH + "/" + id, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readTree(response.body());
  }

  private JsonNode discovery(String endpoint) throws Exception {
    HttpResponse<String> response = send(adminConfig, "GET", SCIM_PATH + endpoint, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readTree(response.body());
  }

  private JsonNode list(String query) throws Exception {
    HttpResponse<String> response = send(adminConfig, "GET", GROUPS_PATH + query, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readTree(response.body());
  }

  private static String encode(String value) {
    return java.net.URLEncoder.encode(value, java.nio.charset.StandardCharsets.UTF_8);
  }

  /** A group body; each of {@code memberIds} is used as given, so a test can pass invalid ones. */
  private static String groupBody(String name, String externalId, String... memberIds) {
    String members = memberIds.length == 0 ? "" : ",\"members\":" + memberValues(memberIds);
    String external = externalId == null ? "" : ",\"externalId\":\"" + externalId + "\"";
    return "{\"displayName\":\"" + name + "\"" + external + members + "}";
  }

  private static String groupBody(String name) {
    return groupBody(name, null);
  }

  private static String memberValues(String... memberIds) {
    return List.of(memberIds).stream()
        .map(memberId -> "{\"value\":\"" + memberId + "\"}")
        .collect(Collectors.joining(",", "[", "]"));
  }

  /**
   * A user in both lists has one row: removing it from one list keeps it a member and in the other
   * list, and removing it from both deletes the row.
   */
  @Test
  public void testUserInBothListsLeavesOneListAtATime() {
    GroupRepository groups = new GroupRepository(null, hibernateConfigurator.getSessionFactory());
    UUID user = UUID.fromString(alice.getId());
    String id = groups.createGroup("both-lists", null, "admin", Set.of(user)).getId().toString();
    groups.updateGroup(id, group -> group.withMemberIds(false, Set.of(user)));
    assertThat(groups.getGroup(id).getMemberIds(true)).containsExactly(user);
    assertThat(groups.getGroup(id).getMemberIds(false)).containsExactly(user);

    groups.updateGroup(id, group -> group.withMemberIds(true, Set.of()));
    assertThat(groups.getGroup(id).getMemberIds(true)).isEmpty();
    assertThat(groups.getGroup(id).getMemberIds(false)).containsExactly(user);

    groups.updateGroup(id, group -> group.withMemberIds(false, Set.of()));
    assertThat(groups.getGroup(id).getMemberIds(true)).isEmpty();
    assertThat(groups.getGroup(id).getMemberIds(false)).isEmpty();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.createQuery("FROM GroupMemberDAO", GroupMemberDAO.class).list()).isEmpty();
    }

    // Leaving the IdP list first keeps the user in the admin list.
    groups.updateGroup(id, group -> group.withMemberIds(true, Set.of(user)));
    groups.updateGroup(id, group -> group.withMemberIds(false, Set.of(user)));
    groups.updateGroup(id, group -> group.withMemberIds(false, Set.of()));
    assertThat(groups.getGroup(id).getMemberIds(true)).containsExactly(user);
    assertThat(groups.getGroup(id).getMemberIds(false)).isEmpty();

    // Moving from one list to the other in one update leaves the user in the new list only.
    groups.updateGroup(
        id, group -> group.withMemberIds(true, Set.of()).withMemberIds(false, Set.of(user)));
    assertThat(groups.getGroup(id).getMemberIds(true)).isEmpty();
    assertThat(groups.getGroup(id).getMemberIds(false)).containsExactly(user);

    // A user in both lists that is deleted is in neither.
    groups.updateGroup(id, group -> group.withMemberIds(true, Set.of(user)));
    new UserRepository(null, hibernateConfigurator.getSessionFactory()).deleteUser(alice.getId());
    assertThat(groups.getGroup(id).getMemberIds(true)).isEmpty();
    assertThat(groups.getGroup(id).getMemberIds(false)).isEmpty();
  }

  private static String op(String op, String path, String value) {
    return "{\"op\":\""
        + op
        + "\""
        + (path == null ? "" : ",\"path\":\"" + path + "\"")
        + (value == null ? "" : ",\"value\":" + value)
        + "}";
  }

  private static String patchBody(String... ops) {
    return "{\"schemas\":[\"" + PATCH_OP + "\"],\"Operations\":[" + String.join(",", ops) + "]}";
  }

  private static Set<String> memberIds(JsonNode group) {
    return group.has("members")
        ? StreamSupport.stream(group.get("members").spliterator(), false)
            .map(member -> member.get("value").asText())
            .collect(Collectors.toSet())
        : Set.of();
  }

  private static List<String> groupNames(JsonNode list) {
    return list.has("Resources")
        ? StreamSupport.stream(list.get("Resources").spliterator(), false)
            .map(group -> group.get("displayName").asText())
            .collect(Collectors.toList())
        : List.of();
  }
}
