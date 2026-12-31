package io.unitycatalog.server.service.sharing;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.RequestHeadersBuilder;
import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.function.Executable;

/**
 * Embedded OpenSharing on a UC server with authorization on, driven over HTTP. Reading table data
 * takes cloud storage that UC vends temporary credentials for, so these cover the API down to
 * resolving the shared table, and pin that a table on the test's local storage can't be read.
 *
 * <p>Starting the server takes longer than any scenario, so they all run on one server, as the
 * tests of one factory: a scenario that fails doesn't keep the ones after it from running. Each
 * scenario is a method of its own, which a failure's stack trace names. It starts with users of its
 * own, and with no share or recipient left of the scenario before it.
 */
public class OpenSharingEmbeddedTest extends BaseAuthCRUDTest {

  private static final String PUBLIC_URL = "https://sharing.example.com";
  private static final String UC = "/api/2.1/unity-catalog";
  private static final String PROVIDER = UC + "/opensharing/provider";
  private static final String PROTOCOL = "/api/1.0/opensharing";
  private static final String CONTROL = "/api/1.0/unity-control";
  private static final String ADD_ORDERS =
      "{\"updates\": [{\"action\": \"ADD\", \"dataObject\": {\"name\": \"main.sales.orders\","
          + " \"type\": \"TABLE\", \"sharedAs\": \"sales.orders\"}}]}";
  private static final String ADD_FILES =
      "{\"updates\": [{\"action\": \"ADD\", \"dataObject\": {\"name\": \"main.sales.files\","
          + " \"type\": \"VOLUME\", \"sharedAs\": \"sales.files\"}}]}";
  private static final String ADD_EVENTS =
      "{\"updates\": [{\"action\": \"ADD\", \"dataObject\": {\"name\": \"main.sales.events\","
          + " \"type\": \"TABLE\", \"sharedAs\": \"sales.events\"}}]}";
  private static final String RAW_SEMICOLON_MESSAGE =
      "A semicolon in a request path must be encoded as %3B";
  private static final String COMMENT = "{\"comment\": \"x\"}";
  private static final String SCIM_USERS = "/api/1.0/unity-control/scim2/Users";
  private static final String DEACTIVATE =
      "{\"schemas\": [\"urn:ietf:params:scim:api:messages:2.0:PatchOp\"],"
          + " \"Operations\": [{\"op\": \"replace\", \"value\": {\"active\": false}}]}";
  private static final String ROTATE_TOKEN = "{\"tokenExpirationDays\": 1}";
  private static final ObjectMapper JSON = new ObjectMapper();

  private WebClient client;
  private String admin;
  private String adminId;
  // How many scenarios have started, which is in the emails of the current one's users.
  private int started;
  private String aliceEmail;
  private String alice;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.OPENSHARING_ENABLED.getKey(), "true");
    serverProperties.setProperty(Property.OPENSHARING_PUBLIC_URL.getKey(), PUBLIC_URL + "/");
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    client = WebClient.of(serverConfig.getServerUrl());
    admin = securityContext.createServiceToken();
    adminId = expect(200, admin, HttpMethod.GET, CONTROL + "/scim2/Me", null).path("id").asText();
    // Admin creates catalog main.
    expect(200, admin, HttpMethod.POST, UC + "/catalogs", "{\"name\": \"main\"}");
    // Admin creates schema main.sales.
    expect(
        200,
        admin,
        HttpMethod.POST,
        UC + "/schemas",
        "{\"name\": \"sales\", \"catalog_name\": \"main\"}");
    String column =
        "{\"name\": \"id\", \"type_text\": \"bigint\", \"type_name\": \"LONG\", \"position\": 0,"
            + " \"nullable\": true, \"type_json\":"
            + " \"{\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":true,"
            + "\\\"metadata\\\":{}}\"}";
    // Admin creates the Delta table main.sales.orders.
    expect(
        200,
        admin,
        HttpMethod.POST,
        UC + "/tables",
        "{\"name\": \"orders\", \"catalog_name\": \"main\", \"schema_name\": \"sales\","
            + " \"table_type\": \"EXTERNAL\", \"data_source_format\": \"DELTA\","
            + " \"storage_location\": \""
            + testDirectoryRoot.resolve("orders").toUri()
            + "\", \"columns\": ["
            + column
            + "]}");
    // Admin creates the managed Iceberg table main.sales.events with UC's Iceberg REST catalog.
    expect(
        200,
        admin,
        HttpMethod.POST,
        UC + "/iceberg/v1/catalogs/main/namespaces/sales/tables",
        "{\"name\": \"events\", \"schema\": {\"type\": \"struct\", \"schema-id\": 0, \"fields\":"
            + " [{\"id\": 1, \"name\": \"id\", \"required\": true, \"type\": \"long\"}]}}");
    // Admin creates the external volume main.sales.files.
    expect(
        200,
        admin,
        HttpMethod.POST,
        UC + "/volumes",
        "{\"name\": \"files\", \"catalog_name\": \"main\", \"schema_name\": \"sales\","
            + " \"volume_type\": \"EXTERNAL\", \"storage_location\": \""
            + testDirectoryRoot.resolve("files").toUri()
            + "\"}");
  }

  /**
   * The scenarios, as tests of their own that run in this order on one server: JUnit sets up and
   * tears down once for the factory, not for each test it returns.
   */
  @TestFactory
  public Stream<DynamicTest> everyScenarioOnOneServer() {
    return Stream.of(
        scenario(
            "providerApiRequiresUnityCatalogPrivileges",
            this::providerApiRequiresUnityCatalogPrivileges),
        scenario("shareGrantsNameAnExistingRecipient", this::shareGrantsNameAnExistingRecipient),
        scenario(
            "unreadableBodiesGetOpenSharingsMalformedRequest",
            this::unreadableBodiesGetOpenSharingsMalformedRequest),
        scenario(
            "startupNamesWhatEmbeddedOpenSharingNeeds",
            this::startupNamesWhatEmbeddedOpenSharingNeeds),
        scenario(
            "unityCatalogRecordsShareAndRecipientOwners",
            this::unityCatalogRecordsShareAndRecipientOwners),
        scenario("adminTransfersASharesOwnership", this::adminTransfersASharesOwnership),
        scenario("transferTakesTheIdOfAnEnabledUser", this::transferTakesTheIdOfAnEnabledUser),
        scenario(
            "transferWaitsForTheOneBeforeItAndReplacesItsOwner(shares, false)",
            () -> transferWaitsForTheOneBeforeItAndReplacesItsOwner("shares", false)),
        scenario(
            "transferWaitsForTheOneBeforeItAndReplacesItsOwner(shares, true)",
            () -> transferWaitsForTheOneBeforeItAndReplacesItsOwner("shares", true)),
        scenario(
            "transferWaitsForTheOneBeforeItAndReplacesItsOwner(recipients, false)",
            () -> transferWaitsForTheOneBeforeItAndReplacesItsOwner("recipients", false)),
        scenario(
            "transferWaitsForTheOneBeforeItAndReplacesItsOwner(recipients, true)",
            () -> transferWaitsForTheOneBeforeItAndReplacesItsOwner("recipients", true)),
        scenario(
            "concurrentTransfersLeaveBothSidesWithTheSameOwner",
            this::concurrentTransfersLeaveBothSidesWithTheSameOwner),
        scenario(
            "metastoreOwnerRecoversAShareWhoseOwnerIsDeleted",
            this::metastoreOwnerRecoversAShareWhoseOwnerIsDeleted),
        scenario("adminTransfersARecipientsOwnership", this::adminTransfersARecipientsOwnership),
        scenario(
            "listingsAreFilteredPerItemAfterPaging", this::listingsAreFilteredPerItemAfterPaging),
        scenario(
            "recipientSeesSharedTableWhileShareOwnerCanReadIt",
            this::recipientSeesSharedTableWhileShareOwnerCanReadIt),
        scenario(
            "recipientLosesSharedTableOnceShareOwnerIsDisabled",
            this::recipientLosesSharedTableOnceShareOwnerIsDisabled),
        scenario(
            "recipientSeesSharedVolumeWhileShareOwnerCanReadIt",
            this::recipientSeesSharedVolumeWhileShareOwnerCanReadIt),
        scenario(
            "recipientLoadsSharedIcebergTableWhileShareOwnerCanReadIt",
            this::recipientLoadsSharedIcebergTableWhileShareOwnerCanReadIt),
        scenario(
            "useRecipientReadsAndRedeemsAnotherOwnersActivationLink",
            this::useRecipientReadsAndRedeemsAnotherOwnersActivationLink),
        scenario(
            "rawSemicolonIsRejectedBeforeAuthentication",
            this::rawSemicolonIsRejectedBeforeAuthentication),
        scenario("requestLogLeavesActivationCodesOut", this::requestLogLeavesActivationCodesOut),
        scenario(
            "recipientLosesSharedTableOnceShareOwnerIsDeleted",
            this::recipientLosesSharedTableOnceShareOwnerIsDeleted));
  }

  /** A scenario that starts clean, also after one that failed, as a test called {@code name}. */
  private DynamicTest scenario(String name, Executable body) {
    return DynamicTest.dynamicTest(
        name,
        () -> {
          try {
            startOver();
          } catch (RuntimeException | Error failure) {
            // sbt reports a dynamic test by its number, and this stack trace names no scenario.
            fail("Could not start over for " + name, failure);
          }
          body.execute();
        });
  }

  /**
   * Starts a scenario: nothing is left of the shares and recipients of the one before it, and alice
   * is a new user, who holds no privilege yet.
   */
  private void startOver() {
    deleteAll("shares");
    deleteAll("recipients");
    started++;
    aliceEmail = email("alice");
    createEnabledUser(aliceEmail);
    alice = token(aliceEmail);
  }

  /**
   * Deletes every share, or every recipient, as the metastore owner. Only an owner can delete one,
   * so the metastore owner first takes over those of other users.
   */
  private void deleteAll(String collection) {
    String all = PROVIDER + "/" + collection;
    for (JsonNode item : expect(200, admin, HttpMethod.GET, all, null).path("items")) {
      String path = all + "/" + item.path("name").asText();
      if (!item.path("ownerId").asText().equals(adminId)) {
        expect(200, admin, HttpMethod.PATCH, path, transfer(adminId));
      }
      expect(204, admin, HttpMethod.DELETE, path, null);
    }
  }

  private void providerApiRequiresUnityCatalogPrivileges() {
    // A request without a token is unauthenticated.
    expect(401, null, HttpMethod.GET, PROVIDER + "/shares", null);
    // A malformed token is UNAUTHENTICATED too.
    JsonNode malformed = expect(401, "not-a-jwt", HttpMethod.GET, PROVIDER + "/shares", null);
    assertThat(malformed.path("errorCode").asText()).isEqualTo("UNAUTHENTICATED");

    // Alice can't create a share without CREATE SHARE.
    expect(403, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    // Alice can't create a recipient without CREATE RECIPIENT.
    expect(403, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));
    // Alice gets CREATE SHARE on the metastore.
    grant("metastore", "metastore", "CREATE SHARE");
    // Alice gets CREATE RECIPIENT on the metastore.
    grant("metastore", "metastore", "CREATE RECIPIENT");
    // Alice creates her share.
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    // Alice creates her recipient, whose activation link is under the public URL.
    assertActivationUrl(
        expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme")));

    // Sharing a table takes the access UC asks for before vending its read credentials.
    expect(403, alice, HttpMethod.PATCH, PROVIDER + "/shares/alice_share", ADD_ORDERS);
    // USE CATALOG and USE SCHEMA still don't let alice add the table.
    grant("catalog", "main", "USE CATALOG");
    // Alice gets USE SCHEMA on main.sales.
    grant("schema", "main.sales", "USE SCHEMA");
    // Without SELECT, alice still can't add the table.
    expect(403, alice, HttpMethod.PATCH, PROVIDER + "/shares/alice_share", ADD_ORDERS);
    // SELECT on the table lets alice add it to her share.
    grant("table", "main.sales.orders", "SELECT");
    // Alice adds the table to her share.
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/alice_share", ADD_ORDERS);
    // The share's tables come back only when the request asks for them.
    String aliceShare = PROVIDER + "/shares/alice_share";
    assertThat(expect(200, alice, HttpMethod.GET, aliceShare, null).path("objects")).isEmpty();
    JsonNode objects =
        expect(200, alice, HttpMethod.GET, aliceShare + "?include_shared_data=true", null)
            .path("objects");
    assertThat(objects).hasSize(1);
    assertThat(objects.get(0).path("name").asText()).isEqualTo("main.sales.orders");
    assertThat(objects.get(0).path("type").asText()).isEqualTo("TABLE");
    assertThat(objects.get(0).path("sharedAs").asText()).isEqualTo("sales.orders");

    // Other users' shares and recipients take USE SHARE and USE RECIPIENT to read, and granting a
    // share to another user's recipient takes USE RECIPIENT. A request grants to one recipient, so
    // one granting to two is refused before either is granted. Revoking takes nothing of the
    // recipient, so it reaches OpenSharing, which finds no grant.
    String alicePermissions = PROVIDER + "/shares/alice_share/permissions";
    // Admin creates a share that alice doesn't own.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/shares", share("admin_share"));
    // Admin creates a recipient that alice doesn't own.
    String globexLink =
        expect(201, admin, HttpMethod.POST, PROVIDER + "/recipients", recipient("globex"))
            .path("activationUrl")
            .asText();
    // Without USE SHARE, alice lists only her own share.
    assertThat(names(expect(200, alice, HttpMethod.GET, PROVIDER + "/shares", null)))
        .containsExactly("alice_share");
    // Without USE SHARE, alice can't read admin's share.
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/shares/admin_share", null);
    // Without USE SHARE, alice can't list who admin's share is granted to.
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/shares/admin_share/permissions", null);
    // Without USE RECIPIENT, alice can't read admin's recipient.
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/recipients/globex", null);
    // Without USE RECIPIENT, alice can't grant her share to admin's recipient.
    expectDenied(alice, HttpMethod.PATCH, alicePermissions, shareWith("globex"));
    // A request that grants to two recipients is refused before either is granted.
    assertThat(
            expect(400, alice, HttpMethod.PATCH, alicePermissions, shareWith("acme", "globex"))
                .path("message")
                .asText())
        .contains("only one recipient");
    // The refused request granted nothing.
    assertThat(grantedTo(alicePermissions)).isEmpty();
    // One recipient written in two cases is one recipient, so alice can grant her share to her
    // own, and the grant is there to read back.
    expect(200, alice, HttpMethod.PATCH, alicePermissions, shareWith("acme", "ACME"));
    assertThat(grantedTo(alicePermissions)).containsExactly("acme");
    // Revoking a grant that doesn't exist reaches OpenSharing, which answers 404.
    expect(404, alice, HttpMethod.PATCH, alicePermissions, unshareWith("globex"));

    // USE SHARE alone lets alice read admin's share, and nothing of admin's recipient.
    grant("metastore", "metastore", "USE SHARE");
    assertThat(names(expect(200, alice, HttpMethod.GET, PROVIDER + "/shares", null)))
        .containsExactlyInAnyOrder("alice_share", "admin_share");
    expect(200, alice, HttpMethod.GET, PROVIDER + "/shares/admin_share", null);
    expect(200, alice, HttpMethod.GET, PROVIDER + "/shares/admin_share/permissions", null);
    assertThat(names(expect(200, alice, HttpMethod.GET, PROVIDER + "/recipients", null)))
        .containsExactly("acme");
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/recipients/globex", null);
    expectDenied(alice, HttpMethod.PATCH, alicePermissions, shareWith("globex"));

    // USE RECIPIENT alone lets alice read admin's recipient, with the activation link it has
    // until the link is used, and grant her share to it. It lets her read nothing of admin's share.
    permissions("metastore", "metastore", "remove", "USE SHARE");
    grant("metastore", "metastore", "USE RECIPIENT");
    assertThat(names(expect(200, alice, HttpMethod.GET, PROVIDER + "/recipients", null)))
        .containsExactlyInAnyOrder("acme", "globex");
    assertThat(
            expect(200, alice, HttpMethod.GET, PROVIDER + "/recipients/globex", null)
                .path("activationUrl")
                .asText())
        .isEqualTo(globexLink);
    expect(200, alice, HttpMethod.PATCH, alicePermissions, shareWith("globex"));
    assertThat(grantedTo(alicePermissions)).containsExactlyInAnyOrder("acme", "globex");
    assertThat(names(expect(200, alice, HttpMethod.GET, PROVIDER + "/shares", null)))
        .containsExactly("alice_share");
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/shares/admin_share", null);
    // Alice gets USE SHARE back.
    grant("metastore", "metastore", "USE SHARE");

    // Neither lets alice change them: that takes ownership, which UC checks first.
    String adminShare = PROVIDER + "/shares/admin_share";
    String globex = PROVIDER + "/recipients/globex";
    // Alice can't update admin's share even with USE SHARE.
    expectDenied(alice, HttpMethod.PATCH, adminShare, COMMENT);
    // Alice can't grant admin's share.
    expectDenied(alice, HttpMethod.PATCH, adminShare + "/permissions", shareWith("acme"));
    // Alice can't revoke admin's share either.
    expectDenied(alice, HttpMethod.PATCH, adminShare + "/permissions", unshareWith("acme"));
    // Alice can't delete admin's share even with USE SHARE.
    expectDenied(alice, HttpMethod.DELETE, adminShare, null);
    // Alice can't change admin's recipient even with USE RECIPIENT.
    expectDenied(alice, HttpMethod.PATCH, globex, COMMENT);
    // Alice can't rotate the recipient's token.
    expectDenied(alice, HttpMethod.POST, globex + "/rotate-token", ROTATE_TOKEN);
    // Alice can't delete the recipient.
    expectDenied(alice, HttpMethod.DELETE, globex, null);

    // Revoking takes nothing of the recipient: without USE RECIPIENT alice can't read admin's
    // recipient any more, and still cuts it off from her share.
    permissions("metastore", "metastore", "remove", "USE RECIPIENT");
    expectDenied(alice, HttpMethod.GET, globex, null);
    expect(200, alice, HttpMethod.PATCH, alicePermissions, unshareWith("globex"));
    assertThat(grantedTo(alicePermissions)).containsExactly("acme");
  }

  private void shareGrantsNameAnExistingRecipient() {
    // Alice gets CREATE SHARE on the metastore.
    grant("metastore", "metastore", "CREATE SHARE");
    // Alice gets CREATE RECIPIENT on the metastore.
    grant("metastore", "metastore", "CREATE RECIPIENT");
    // Alice creates a share.
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    // Alice creates two recipients.
    for (String name : List.of("acme", "initech")) {
      expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient(name));
    }
    String permissions = PROVIDER + "/shares/alice_share/permissions";

    // A grant without a recipient's name, or with a blank one, names no recipient for UC to
    // check, and OpenSharing refuses it.
    for (String unnamed : List.of("", "\"recipientName\": \" \", ")) {
      String grant = "{\"changes\": [{" + unnamed + "\"add\": [\"SELECT\"]}]}";
      JsonNode refused = expect(400, alice, HttpMethod.PATCH, permissions, grant);
      assertThat(refused.path("errorCode").asText()).as(grant).isEqualTo("INVALID_PARAMETER_VALUE");
      assertThat(grantedTo(permissions)).as(grant).isEmpty();
    }
    // A grant to a recipient that doesn't exist is OpenSharing's 404.
    JsonNode unknown = expect(404, alice, HttpMethod.PATCH, permissions, shareWith("nope"));
    assertThat(unknown.path("errorCode").asText()).isEqualTo("RESOURCE_DOES_NOT_EXIST");
    assertThat(grantedTo(permissions)).isEmpty();

    // One request can grant the share to one recipient and revoke it from another.
    expect(200, alice, HttpMethod.PATCH, permissions, shareWith("acme"));
    assertThat(grantedTo(permissions)).containsExactly("acme");
    expect(
        200,
        alice,
        HttpMethod.PATCH,
        permissions,
        "{\"changes\": [{\"recipientName\": \"initech\", \"add\": [\"SELECT\"]},"
            + " {\"recipientName\": \"acme\", \"remove\": [\"SELECT\"]}]}");
    assertThat(grantedTo(permissions)).containsExactly("initech");

    // The metastore owner can grant a share of their own to another user's recipient.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/shares", share("admin_share"));
    String adminPermissions = PROVIDER + "/shares/admin_share/permissions";
    expect(200, admin, HttpMethod.PATCH, adminPermissions, shareWith("acme"));
    assertThat(grantedTo(admin, adminPermissions)).containsExactly("acme");
  }

  /** A body the provider API can't read gets OpenSharing's own 400, without the body's text. */
  private void unreadableBodiesGetOpenSharingsMalformedRequest() {
    for (String body : List.of("{\"name\": LEAKME123}", "[\"LEAKME123\"]", "")) {
      JsonNode error = expect(400, admin, HttpMethod.POST, PROVIDER + "/shares", body);
      assertThat(error.path("errorCode").asText()).as(body).isEqualTo("MALFORMED_REQUEST");
      assertThat(error.path("message").asText()).as(body).isEqualTo("request body is malformed");
    }
  }

  private void startupNamesWhatEmbeddedOpenSharingNeeds() {
    // The server's properties, without the public URL.
    Properties withoutPublicUrl = new Properties();
    withoutPublicUrl.putAll(serverProperties);
    withoutPublicUrl.remove(Property.OPENSHARING_PUBLIC_URL.getKey());
    // Building the server fails, and the error names the missing setting.
    assertThatThrownBy(
            () ->
                UnityCatalogServer.builder()
                    .serverProperties(new ServerProperties(withoutPublicUrl))
                    .hibernateConfigurator(hibernateConfigurator)
                    .configurationFolder(configurationFolder)
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(Property.OPENSHARING_PUBLIC_URL.getKey());
  }

  private void unityCatalogRecordsShareAndRecipientOwners() {
    // Alice gets CREATE SHARE on the metastore.
    grant("metastore", "metastore", "CREATE SHARE");
    // Alice gets CREATE RECIPIENT on the metastore.
    grant("metastore", "metastore", "CREATE RECIPIENT");
    // Alice creates her share.
    JsonNode created =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    String shareId = created.path("id").asText();
    String aliceId = created.path("ownerId").asText();
    assertThat(authorizerRecords(shareId)).containsExactly(aliceId + " OWNER");
    // Alice creates her recipient.
    String recipientId =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"))
            .path("id")
            .asText();
    assertThat(authorizerRecords(recipientId)).containsExactly(aliceId + " OWNER");

    // Reading one takes ownership, which UC records as OpenSharing creates it, or what the
    // metastore owner holds. Names resolve in any case, as OpenSharing's do.
    for (String token : List.of(alice, admin)) {
      // The owner and the metastore owner read the share by a differently cased name.
      expect(200, token, HttpMethod.GET, PROVIDER + "/shares/Alice_Share", null);
      // Both can read alice's recipient too.
      expect(200, token, HttpMethod.GET, PROVIDER + "/recipients/acme", null);
    }
    // An unknown share name is OpenSharing's 404.
    JsonNode missing = expect(404, alice, HttpMethod.GET, PROVIDER + "/shares/nope", null);
    assertThat(missing.path("errorCode").asText()).isEqualTo("RESOURCE_DOES_NOT_EXIST");
    // So is an unknown recipient name.
    expect(404, alice, HttpMethod.GET, PROVIDER + "/recipients/nope", null);

    // Changing one takes ownership alone.
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/alice_share", COMMENT);
    // Alice can change her recipient.
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/recipients/acme", COMMENT);
    // Alice can rotate her recipient's token.
    expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients/acme/rotate-token", ROTATE_TOKEN);
    // Admin, who doesn't own the share, can't change it.
    expectDenied(admin, HttpMethod.PATCH, PROVIDER + "/shares/alice_share", COMMENT);
    // Nor can admin delete alice's recipient.
    expectDenied(admin, HttpMethod.DELETE, PROVIDER + "/recipients/acme", null);

    // Deleting one leaves nothing about its id in UC's authorizer.
    expect(204, alice, HttpMethod.DELETE, PROVIDER + "/shares/alice_share", null);
    assertThat(authorizerRecords(shareId)).isEmpty();
    // Alice deletes her recipient.
    expect(204, alice, HttpMethod.DELETE, PROVIDER + "/recipients/acme", null);
    assertThat(authorizerRecords(recipientId)).isEmpty();
    // Deleting a share that doesn't exist is OpenSharing's 404.
    JsonNode gone = expect(404, alice, HttpMethod.DELETE, PROVIDER + "/shares/alice_share", null);
    assertThat(gone.path("errorCode").asText()).isEqualTo("RESOURCE_DOES_NOT_EXIST");

    // Ownership is recorded by id, so a share or recipient made again under the same name is
    // its new creator's alone.
    // Admin recreates a share under alice's old share's name.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    // Admin recreates a recipient under alice's old recipient's name.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));
    // Alice can't read the recreated share.
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/shares/alice_share", null);
    // Alice can't read the recreated recipient.
    expectDenied(alice, HttpMethod.GET, PROVIDER + "/recipients/acme", null);
    // Alice can't delete the recreated share.
    expectDenied(alice, HttpMethod.DELETE, PROVIDER + "/shares/alice_share", null);
  }

  private void adminTransfersASharesOwnership() throws IOException {
    // CREATE SHARE on the metastore lets alice create a share.
    grant("metastore", "metastore", "CREATE SHARE");
    // Alice creates her share.
    String shareId =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"))
            .path("id")
            .asText();
    String bob = createEnabledUserReturningId(email("bob"));
    String bobToken = token(email("bob"));
    String transfer = transfer(bob);
    String path = PROVIDER + "/shares/alice_share";

    // A transfer takes a catalog admin, and rides on no other change. Alice owns the share, so
    // UC lets her PATCH it and OpenSharing's own admin check denies the transfer.
    assertThat(expect(403, alice, HttpMethod.PATCH, path, transfer).path("message").asText())
        .isEqualTo("only an admin of the catalog may change the owner of share 'alice_share'");
    // A transfer combined with another change is an invalid request.
    JsonNode refused =
        expect(
            400,
            admin,
            HttpMethod.PATCH,
            path,
            "{\"comment\": \"x\", \"ownerId\": \"" + bob + "\"}");
    assertThat(refused.path("errorCode").asText()).isEqualTo("INVALID_PARAMETER_VALUE");
    // A catalog admin can transfer the share's owner.
    JsonNode transferred = expect(200, admin, HttpMethod.PATCH, path, transfer);
    assertThat(transferred.path("ownerId").asText()).isEqualTo(bob);

    // UC's owner record moved with it: the new owner keeps the share, the old one loses it.
    assertThat(authorizerRecords(shareId)).containsExactly(bob + " OWNER");
    expect(200, bobToken, HttpMethod.PATCH, path, COMMENT);
    // The previous owner can no longer change the share.
    expectDenied(alice, HttpMethod.PATCH, path, COMMENT);
  }

  private void transferTakesTheIdOfAnEnabledUser() throws IOException {
    // CREATE SHARE on the metastore lets alice create a share.
    grant("metastore", "metastore", "CREATE SHARE");
    // Alice creates her share.
    JsonNode created =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    String shareId = created.path("id").asText();
    String aliceId = created.path("ownerId").asText();
    String path = PROVIDER + "/shares/alice_share";
    String disabled = createEnabledUserReturningId(email("carol"));
    assertThat(scim(HttpMethod.PATCH, "/" + disabled, DEACTIVATE).status().code()).isEqualTo(200);

    // An id that names no user is refused as UC refuses an unknown owner of its own objects, and
    // one that is no id, or names a disabled user, as an invalid parameter.
    JsonNode unknown = expect(404, admin, HttpMethod.PATCH, path, transfer(UUID.randomUUID()));
    assertThat(unknown.path("errorCode").asText()).isEqualTo("RESOURCE_DOES_NOT_EXIST");
    for (String refused : List.of("not-a-uuid", disabled)) {
      JsonNode invalid = expect(400, admin, HttpMethod.PATCH, path, transfer(refused));
      assertThat(invalid.path("errorCode").asText())
          .as(refused)
          .isEqualTo("INVALID_PARAMETER_VALUE");
    }
    // A refused transfer leaves the share with its owner on both sides.
    assertThat(expect(200, admin, HttpMethod.GET, path, null).path("ownerId").asText())
        .isEqualTo(aliceId);
    assertThat(authorizerRecords(shareId)).containsExactly(aliceId + " OWNER");
    expect(200, alice, HttpMethod.PATCH, path, COMMENT);

    // An id in another case names the same user, and both sides record the user's own id.
    String bob = createEnabledUserReturningId(email("bob"));
    String bobToken = token(email("bob"));
    JsonNode transferred =
        expect(200, admin, HttpMethod.PATCH, path, transfer(bob.toUpperCase(Locale.ROOT)));
    assertThat(transferred.path("ownerId").asText()).isEqualTo(bob);
    assertThat(authorizerRecords(shareId)).containsExactly(bob + " OWNER");
    expect(200, bobToken, HttpMethod.PATCH, path, COMMENT);
    expectDenied(alice, HttpMethod.PATCH, path, COMMENT);
  }

  private void transferWaitsForTheOneBeforeItAndReplacesItsOwner(
      String collection, boolean backToAlice) throws Exception {
    boolean share = collection.equals("shares");
    // CREATE SHARE or CREATE RECIPIENT on the metastore lets alice create one.
    grant("metastore", "metastore", share ? "CREATE SHARE" : "CREATE RECIPIENT");
    // Alice creates her share or recipient.
    JsonNode created =
        expect(
            201,
            alice,
            HttpMethod.POST,
            PROVIDER + "/" + collection,
            share ? share("acme") : recipient("acme"));
    UUID id = UUID.fromString(created.path("id").asText());
    String aliceId = created.path("ownerId").asText();
    String bob = createEnabledUserReturningId(email("bob"));
    String carol = createEnabledUserReturningId(email("carol"));
    Map<String, String> tokens =
        Map.of(aliceId, alice, bob, token(email("bob")), carol, token(email("carol")));
    String newOwner = backToAlice ? aliceId : carol;
    String path = PROVIDER + "/" + collection + "/acme";

    // A change that hasn't committed holds the object's row: it gives the object to bob and sets
    // its comment. The admin's transfer waits for the row and then replaces bob, the owner it
    // finds: also when it gives the object back to alice, its owner when the transfer arrived.
    // The comment it read before the wait isn't written back, so the held change's comment stays.
    JsonNode transferred =
        runBlockedByHeldWrite(
            session -> {
              int moved =
                  session
                      .createNativeMutationQuery(
                          "UPDATE os_"
                              + collection
                              + " SET owner_id = :owner, comment = 'held' WHERE name = 'acme'")
                      .setParameter("owner", bob)
                      .executeUpdate();
              assertThat(moved).isEqualTo(1);
              JCasbinAuthorizer.replaceOwner(session, id, UUID.fromString(bob));
            },
            () -> expect(200, admin, HttpMethod.PATCH, path, transfer(newOwner)));

    assertThat(transferred.path("ownerId").asText()).isEqualTo(newOwner);
    assertThat(expect(200, admin, HttpMethod.GET, path, null).path("comment").asText())
        .isEqualTo("held");
    expectOwner(id.toString(), path, newOwner, tokens);
  }

  private void concurrentTransfersLeaveBothSidesWithTheSameOwner() throws IOException {
    // CREATE SHARE on the metastore lets alice create a share.
    grant("metastore", "metastore", "CREATE SHARE");
    // Alice creates her share.
    JsonNode created =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("alice_share"));
    String shareId = created.path("id").asText();
    String bob = createEnabledUserReturningId(email("bob"));
    String carol = createEnabledUserReturningId(email("carol"));
    Map<String, String> tokens =
        Map.of(
            created.path("ownerId").asText(),
            alice,
            bob,
            token(email("bob")),
            carol,
            token(email("carol")));
    String path = PROVIDER + "/shares/alice_share";

    for (int round = 0; round < 20; round++) {
      // Admin transfers the share to bob and to carol at the same time.
      List<CompletableFuture<AggregatedHttpResponse>> transfers =
          Stream.of(bob, carol)
              .map(owner -> send(admin, HttpMethod.PATCH, path, transfer(owner)))
              .toList();
      for (CompletableFuture<AggregatedHttpResponse> transfer : transfers) {
        AggregatedHttpResponse response = transfer.join();
        assertThat(response.status().code()).as(response.contentUtf8()).isEqualTo(200);
      }
      // Whichever transfer ran last, both sides name its owner.
      String owner = expect(200, admin, HttpMethod.GET, path, null).path("ownerId").asText();
      assertThat(owner).as("round %s", round).isIn(bob, carol);
      expectOwner(shareId, path, owner, tokens);
    }
  }

  private void metastoreOwnerRecoversAShareWhoseOwnerIsDeleted() throws IOException {
    String dave = createEnabledUserReturningId(email("dave"));
    String daveToken = token(email("dave"));
    // CREATE SHARE on the metastore lets dave create a share.
    permissions(email("dave"), "metastore", "metastore", "add", "CREATE SHARE");
    String shareId =
        expect(201, daveToken, HttpMethod.POST, PROVIDER + "/shares", share("dave_share"))
            .path("id")
            .asText();
    String path = PROVIDER + "/shares/dave_share";

    // Deleting a user clears what UC's authorizer holds about them, so the share has no owner
    // there, while OpenSharing still names the deleted user.
    assertThat(scim(HttpMethod.DELETE, "/" + dave, null).status().code()).isEqualTo(200);
    assertThat(authorizerRecords(shareId)).isEmpty();
    assertThat(expect(200, admin, HttpMethod.GET, path, null).path("ownerId").asText())
        .isEqualTo(dave);
    // The metastore owner can't change the share, as before, but can transfer it.
    expectDenied(admin, HttpMethod.PATCH, path, COMMENT);
    String bob = createEnabledUserReturningId(email("bob"));
    String bobToken = token(email("bob"));
    expect(200, admin, HttpMethod.PATCH, path, transfer(bob));
    // The new owner changes and deletes it.
    expect(200, bobToken, HttpMethod.PATCH, path, COMMENT);
    expect(204, bobToken, HttpMethod.DELETE, path, null);
  }

  private void adminTransfersARecipientsOwnership() throws IOException {
    // CREATE RECIPIENT on the metastore lets alice create a recipient.
    grant("metastore", "metastore", "CREATE RECIPIENT");
    // Alice creates her recipient.
    JsonNode created =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));
    String recipientId = created.path("id").asText();
    String aliceId = created.path("ownerId").asText();
    String bob = createEnabledUserReturningId(email("bob"));
    String bobToken = token(email("bob"));
    String path = PROVIDER + "/recipients/acme";

    // A transfer takes a catalog admin, and rides on no other change. Alice owns the recipient,
    // so UC lets her PATCH it and OpenSharing's own admin check denies the transfer.
    assertThat(expect(403, alice, HttpMethod.PATCH, path, transfer(bob)).path("message").asText())
        .isEqualTo("only an admin of the catalog may change the owner of recipient 'acme'");
    // As for a share, an id that names no user or is no id is refused, and leaves the recipient
    // with its owner on both sides.
    expect(404, admin, HttpMethod.PATCH, path, transfer(UUID.randomUUID()));
    expect(400, admin, HttpMethod.PATCH, path, transfer("not-a-uuid"));
    assertThat(authorizerRecords(recipientId)).containsExactly(aliceId + " OWNER");
    expect(200, alice, HttpMethod.PATCH, path, COMMENT);
    // A catalog admin can transfer the recipient, and both sides record the new owner's own id
    // for one written in another case.
    JsonNode transferred =
        expect(200, admin, HttpMethod.PATCH, path, transfer(bob.toUpperCase(Locale.ROOT)));
    assertThat(transferred.path("ownerId").asText()).isEqualTo(bob);

    // UC's owner record moved with it: the new owner keeps the recipient, the old one loses it.
    assertThat(authorizerRecords(recipientId)).containsExactly(bob + " OWNER");
    expect(200, bobToken, HttpMethod.PATCH, path, COMMENT);
    // The new owner can rotate the recipient's token, which comes with a new activation link.
    assertActivationUrl(
        expect(201, bobToken, HttpMethod.POST, path + "/rotate-token", ROTATE_TOKEN));
    // The previous owner can no longer change the recipient.
    expectDenied(alice, HttpMethod.PATCH, path, COMMENT);
  }

  private void listingsAreFilteredPerItemAfterPaging() {
    // CREATE SHARE on the metastore lets alice create shares.
    grant("metastore", "metastore", "CREATE SHARE");
    // CREATE RECIPIENT on the metastore lets alice create recipients.
    grant("metastore", "metastore", "CREATE RECIPIENT");
    // Admin's first share, which alice can't see.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/shares", share("a_share"));
    // Admin's second share, which alice can't see.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/shares", share("b_share"));
    // Alice's own share, the only one she can see.
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("c_share"));
    // Admin's recipients, which alice can't see, named to come before and after hers.
    expect(201, admin, HttpMethod.POST, PROVIDER + "/recipients", recipient("aardvark"));
    expect(201, admin, HttpMethod.POST, PROVIDER + "/recipients", recipient("globex"));
    // Alice's own recipient, the only one she can see.
    expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));

    // As in UC's own listings, a page is filtered after it is read, so alice's only share comes
    // on the last of three one-share pages.
    assertThat(pagesOfOne(alice, PROVIDER + "/shares"))
        .containsExactly(List.of(), List.of(), List.of("c_share"));
    // Recipients carry their activation links, so other users' are dropped the same way: alice's
    // only recipient comes between two empty pages.
    assertThat(pagesOfOne(alice, PROVIDER + "/recipients"))
        .containsExactly(List.of(), List.of("acme"), List.of());
    // The metastore owner sees every recipient.
    assertThat(names(expect(200, admin, HttpMethod.GET, PROVIDER + "/recipients", null)))
        .containsExactly("aardvark", "acme", "globex");
  }

  /** The names on each page of {@code listing}, read one item a page as {@code token}'s user. */
  private List<List<String>> pagesOfOne(String token, String listing) {
    List<List<String>> pages = new ArrayList<>();
    String next = null;
    do {
      String query = next == null ? "" : "&pageToken=" + URLEncoder.encode(next, UTF_8);
      JsonNode page = expect(200, token, HttpMethod.GET, listing + "?maxResults=1" + query, null);
      pages.add(names(page));
      next = page.path("nextPageToken").isTextual() ? page.path("nextPageToken").asText() : null;
    } while (next != null);
    return pages;
  }

  private void recipientSeesSharedTableWhileShareOwnerCanReadIt() {
    // Alice shares main.sales.orders with her recipient acme.
    JsonNode acme = aliceSharesOrdersWithAcme();

    // Recipients are pointed at the public url, and activate once.
    String activationUrl = acme.path("activationUrl").asText();
    assertThat(activationUrl).startsWith(PUBLIC_URL + PROTOCOL + "/activations/");
    String activation = URI.create(activationUrl).getPath();
    // Activation gives a profile file whose endpoint is the public URL's protocol path.
    JsonNode profile = expect(200, null, HttpMethod.GET, activation, null);
    assertThat(profile.path("endpoint").asText()).isEqualTo(PUBLIC_URL + PROTOCOL);
    // It also names the Iceberg REST catalog that OpenSharing 0.2.0 serves under the protocol path.
    assertThat(profile.path("icebergEndpoint").asText())
        .isEqualTo(PUBLIC_URL + PROTOCOL + "/iceberg");
    // An activation link works only once.
    expect(404, null, HttpMethod.GET, activation, null);
    String token = profile.path("bearerToken").asText();

    String tables = PROTOCOL + "/shares/sales/schemas/sales/tables";
    // With the profile's token, the recipient lists the share.
    assertThat(names(expect(200, token, HttpMethod.GET, PROTOCOL + "/shares", null)))
        .containsExactly("sales");
    // It lists the share's table.
    assertThat(names(expect(200, token, HttpMethod.GET, tables, null))).containsExactly("orders");
    // It reads the table's metadata, a Delta table.
    assertThat(expect(200, token, HttpMethod.GET, tables + "/orders", null).path("format"))
        .hasToString("[\"delta\"]");
    // The share holds no volume, and its Iceberg REST catalog has no Iceberg table.
    assertThat(
            names(expect(200, token, HttpMethod.GET, PROTOCOL + "/shares/sales/all-volumes", null)))
        .isEmpty();
    String icebergTables = PROTOCOL + "/iceberg/v1/shares/sales/namespaces/sales/tables";
    assertThat(expect(200, token, HttpMethod.GET, icebergTables, null).path("identifiers"))
        .isEmpty();
    // Both take the recipient's token too.
    expect(401, null, HttpMethod.GET, PROTOCOL + "/shares/sales/all-volumes", null);
    expect(401, null, HttpMethod.GET, icebergTables, null);

    // Recipient tokens are OpenSharing's: UC does not take them, and the protocol needs one.
    expect(401, token, HttpMethod.GET, UC + "/catalogs", null);
    // The protocol refuses a request without a token.
    JsonNode anonymous = expect(401, null, HttpMethod.GET, PROTOCOL + "/shares", null);
    assertThat(anonymous.path("errorCode").asText()).isEqualTo("UNAUTHENTICATED");
    // The protocol refuses a UC access token too.
    expect(401, alice, HttpMethod.GET, PROTOCOL + "/shares", null);

    // Reading takes temporary credentials for the table's storage. UC vends none for the local
    // storage this table is on, so the catalog fails the requests that read it.
    for (String read : List.of("/query", "/temporary-table-credentials")) {
      JsonNode unread = expect(502, token, HttpMethod.POST, tables + "/orders" + read, "{}");
      assertThat(unread.path("errorCode").asText()).as(read).isEqualTo("CATALOG_ERROR");
    }

    // The table is resolved with the share owner's access, so a recipient loses it with them. To
    // the recipient it is gone, as if dropped, and nothing is vended for it.
    revoke("table", "main.sales.orders", "SELECT");
    // The recipient then gets a 404 for the table.
    expect(404, token, HttpMethod.GET, tables + "/orders", null);
    for (String read : List.of("/query", "/temporary-table-credentials")) {
      expect(404, token, HttpMethod.POST, tables + "/orders" + read, "{}");
    }
    // The listing shows what was shared, so it still names the table.
    assertThat(names(expect(200, token, HttpMethod.GET, tables, null))).containsExactly("orders");
  }

  private void recipientLosesSharedTableOnceShareOwnerIsDisabled() {
    // Alice shares main.sales.orders with her recipient acme.
    JsonNode acme = aliceSharesOrdersWithAcme();
    String activation = URI.create(acme.path("activationUrl").asText()).getPath();
    // Acme activates its link and keeps the profile's token.
    String token = expect(200, null, HttpMethod.GET, activation, null).path("bearerToken").asText();
    String orders = PROTOCOL + "/shares/sales/schemas/sales/tables/orders";
    // The recipient can read the table while alice can.
    expect(200, token, HttpMethod.GET, orders, null);

    // Deactivating alice keeps her privileges, SELECT on the table among them.
    String aliceId =
        expect(200, alice, HttpMethod.GET, CONTROL + "/scim2/Me", null).path("id").asText();
    expect(200, admin, HttpMethod.PATCH, CONTROL + "/scim2/Users/" + aliceId, DEACTIVATE);
    JsonNode privileges =
        expect(200, admin, HttpMethod.GET, UC + "/permissions/table/main.sales.orders", null);
    assertThat(privileges.findValuesAsText("principal")).contains(aliceEmail);
    // A disabled owner can't read the table, so the recipient gets a 404 for it.
    expect(404, token, HttpMethod.GET, orders, null);
  }

  private void recipientSeesSharedVolumeWhileShareOwnerCanReadIt() {
    grant("metastore", "metastore", "CREATE SHARE");
    grant("metastore", "metastore", "CREATE RECIPIENT");
    grant("catalog", "main", "USE CATALOG");
    grant("schema", "main.sales", "USE SCHEMA");
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("sales"));
    // Sharing a volume takes the access UC asks for before vending its read credentials.
    expect(403, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales", ADD_FILES);
    // READ VOLUME on the volume lets alice add it to her share.
    grant("volume", "main.sales.files", "READ VOLUME");
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales", ADD_FILES);
    // A table may take the same alias, since a share's aliases are unique per type.
    grant("table", "main.sales.orders", "SELECT");
    expect(
        200,
        alice,
        HttpMethod.PATCH,
        PROVIDER + "/shares/sales",
        "{\"updates\": [{\"action\": \"ADD\", \"dataObject\": {\"name\": \"main.sales.orders\","
            + " \"type\": \"TABLE\", \"sharedAs\": \"sales.files\"}}]}");
    JsonNode acme =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales/permissions", shareWith("acme"));
    String activation = URI.create(acme.path("activationUrl").asText()).getPath();
    String token = expect(200, null, HttpMethod.GET, activation, null).path("bearerToken").asText();

    String volumes = PROTOCOL + "/shares/sales/schemas/sales/volumes";
    // The recipient lists the table under the alias too, apart from the volume.
    assertThat(
            names(
                expect(
                    200,
                    token,
                    HttpMethod.GET,
                    PROTOCOL + "/shares/sales/schemas/sales/tables",
                    null)))
        .containsExactly("files");
    // The recipient lists the schema's volumes, and all of the share's.
    assertThat(names(expect(200, token, HttpMethod.GET, volumes, null))).containsExactly("files");
    assertThat(
            names(expect(200, token, HttpMethod.GET, PROTOCOL + "/shares/sales/all-volumes", null)))
        .containsExactly("files");
    // It gets the volume, which names the volume's id in UC.
    String volumeId =
        expect(200, admin, HttpMethod.GET, UC + "/volumes/main.sales.files", null)
            .path("volume_id")
            .asText();
    assertThat(expect(200, token, HttpMethod.GET, volumes + "/files", null).path("id").asText())
        .isEqualTo(volumeId);
    // Reading takes temporary credentials for the volume's storage. UC vends none for the local
    // storage this volume is on, so the catalog fails the request.
    String credentials = volumes + "/files/temporary-volume-credentials";
    JsonNode unread = expect(502, token, HttpMethod.POST, credentials, null);
    assertThat(unread.path("errorCode").asText()).isEqualTo("CATALOG_ERROR");

    // The volume is resolved with the share owner's access, so a recipient loses it with them.
    revoke("volume", "main.sales.files", "READ VOLUME");
    expect(404, token, HttpMethod.GET, volumes + "/files", null);
    expect(404, token, HttpMethod.POST, credentials, null);
    // The listing shows what was shared, so it still names the volume.
    assertThat(names(expect(200, token, HttpMethod.GET, volumes, null))).containsExactly("files");
  }

  private void recipientLoadsSharedIcebergTableWhileShareOwnerCanReadIt() {
    grant("metastore", "metastore", "CREATE SHARE");
    grant("metastore", "metastore", "CREATE RECIPIENT");
    grant("catalog", "main", "USE CATALOG");
    grant("schema", "main.sales", "USE SCHEMA");
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("sales"));
    // Sharing an Iceberg table takes SELECT on it, as for a Delta table.
    expect(403, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales", ADD_EVENTS);
    grant("table", "main.sales.events", "SELECT");
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales", ADD_EVENTS);
    JsonNode acme =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales/permissions", shareWith("acme"));
    String activation = URI.create(acme.path("activationUrl").asText()).getPath();
    JsonNode profile = expect(200, null, HttpMethod.GET, activation, null);
    // The profile file names the Iceberg REST catalog, under the protocol's endpoint.
    assertThat(profile.path("icebergEndpoint").asText())
        .isEqualTo(PUBLIC_URL + PROTOCOL + "/iceberg");
    String token = profile.path("bearerToken").asText();

    // The protocol reports the table as an Iceberg table.
    assertThat(
            expect(
                    200,
                    token,
                    HttpMethod.GET,
                    PROTOCOL + "/shares/sales/schemas/sales/tables/events",
                    null)
                .path("format"))
        .hasToString("[\"iceberg\"]");
    String iceberg = PROTOCOL + "/iceberg/v1";
    // In the Iceberg REST catalog, the share is a warehouse.
    assertThat(
            expect(200, token, HttpMethod.GET, iceberg + "/config?warehouse=sales", null)
                .path("overrides")
                .path("prefix")
                .asText())
        .isEqualTo("shares/sales");
    String tables = iceberg + "/shares/sales/namespaces/sales/tables";
    // Its schema lists the table.
    assertThat(
            expect(200, token, HttpMethod.GET, tables, null)
                .path("identifiers")
                .findValuesAsText("name"))
        .containsExactly("events");
    // Loading the table returns the metadata UC's own Iceberg REST catalog has for it.
    JsonNode own =
        expect(
            200,
            admin,
            HttpMethod.GET,
            UC + "/iceberg/v1/catalogs/main/namespaces/sales/tables/events",
            null);
    JsonNode shared = expect(200, token, HttpMethod.GET, tables + "/events", null);
    // The same file, which UC's own catalog names by its local path.
    assertThat(URI.create(shared.path("metadata-location").asText()).getPath())
        .isEqualTo(own.path("metadata-location").asText());
    assertThat(shared.path("metadata").path("table-uuid").asText())
        .isEqualTo(own.path("metadata").path("table-uuid").asText());
    // A client may ask for only the snapshots a branch or tag refers to; the table has none yet.
    JsonNode referenced =
        expect(200, token, HttpMethod.GET, tables + "/events?snapshots=refs", null);
    assertThat(referenced.path("metadata-location")).isEqualTo(shared.path("metadata-location"));
    assertThat(referenced.path("metadata").path("snapshots")).isEmpty();

    // The table is resolved with the share owner's access, so a recipient loses it with them.
    revoke("table", "main.sales.events", "SELECT");
    expect(404, token, HttpMethod.GET, tables + "/events", null);
  }

  private void useRecipientReadsAndRedeemsAnotherOwnersActivationLink() throws IOException {
    // Alice shares main.sales.orders with her recipient acme, which hasn't activated.
    String link = aliceSharesOrdersWithAcme().path("activationUrl").asText();
    createEnabledUserReturningId(email("bob"));
    String bob = token(email("bob"));

    // Without USE RECIPIENT, bob can't read alice's recipient, nor its link.
    expectDenied(bob, HttpMethod.GET, PROVIDER + "/recipients/acme", null);
    // USE RECIPIENT reads every recipient with its activation link, and whoever has a link can
    // open it. So bob gets acme's token, and with it what acme is granted.
    permissions(email("bob"), "metastore", "metastore", "add", "USE RECIPIENT");
    assertThat(
            expect(200, bob, HttpMethod.GET, PROVIDER + "/recipients/acme", null)
                .path("activationUrl")
                .asText())
        .isEqualTo(link);
    String activation = URI.create(link).getPath();
    String token = expect(200, null, HttpMethod.GET, activation, null).path("bearerToken").asText();
    assertThat(names(expect(200, token, HttpMethod.GET, PROTOCOL + "/shares", null)))
        .containsExactly("sales");
    // The link is used up, and the recipient no longer comes with one.
    expect(404, null, HttpMethod.GET, activation, null);
    assertThat(
            expect(200, alice, HttpMethod.GET, PROVIDER + "/recipients/acme", null)
                .has("activationUrl"))
        .isFalse();
  }

  private void requestLogLeavesActivationCodesOut() {
    // Alice shares main.sales.orders with her recipient acme.
    String activation =
        URI.create(aliceSharesOrdersWithAcme().path("activationUrl").asText()).getPath();
    String code = activation.substring(activation.lastIndexOf('/') + 1);

    // A link written another way finds no route, so its code is still unused. The request log
    // leaves the code out of such a request too: it ends after the activation path when the
    // request names it, and after the API's path otherwise.
    Map<String, String> misspelled =
        Map.of(
            PROTOCOL + "/ACTIVATIONS/" + code,
            PROTOCOL + "/ACTIVATIONS/<redacted>",
            PROTOCOL.toUpperCase(Locale.ROOT) + "/Activations/" + code,
            PROTOCOL.toUpperCase(Locale.ROOT) + "/Activations/<redacted>",
            PROTOCOL + "/./activations/" + code,
            PROTOCOL + "/./activations/<redacted>",
            PROTOCOL + "/activations%2F" + code,
            PROTOCOL + "/activations/<redacted>",
            PROTOCOL + "/activations%252F" + code,
            PROTOCOL + "/<redacted>",
            PROTOCOL + "/activation/" + code,
            PROTOCOL + "/<redacted>",
            PROTOCOL + "/activations%20/" + code,
            PROTOCOL + "/<redacted>");
    misspelled.forEach(
        (path, loggedPath) -> {
          List<String> logged =
              requestLog(
                  () ->
                      assertThat(call(null, HttpMethod.GET, path, null).status().code())
                          .as(path)
                          .isEqualTo(404));
          assertThat(logged).containsExactly("GET " + loggedPath);
        });
    // Outside OpenSharing's API, a request that finds no route is logged as it was sent.
    assertThat(
            requestLog(
                () ->
                    assertThat(
                            call(null, HttpMethod.GET, "/api/1.0/elsewhere", null).status().code())
                        .isEqualTo(404)))
        .containsExactly("GET /api/1.0/elsewhere");

    // Whoever has the code gets the recipient's token, so UC's request log records the request
    // without it.
    List<String> logged = requestLog(() -> expect(200, null, HttpMethod.GET, activation, null));

    assertThat(logged).containsExactly("GET " + PROTOCOL + "/activations/<redacted>");
    assertThat(logged).noneMatch(line -> line.contains(code));
  }

  private void recipientLosesSharedTableOnceShareOwnerIsDeleted() {
    // Alice shares main.sales.orders with her recipient acme.
    JsonNode acme = aliceSharesOrdersWithAcme();
    String activation = URI.create(acme.path("activationUrl").asText()).getPath();
    // Acme activates its link and keeps the profile's token.
    String token = expect(200, null, HttpMethod.GET, activation, null).path("bearerToken").asText();
    String orders = PROTOCOL + "/shares/sales/schemas/sales/tables/orders";
    // The recipient can read the table while alice can.
    expect(200, token, HttpMethod.GET, orders, null);

    // UC keeps a deleted user, disabled, and a disabled owner can't read the table either.
    String aliceId =
        expect(200, alice, HttpMethod.GET, CONTROL + "/scim2/Me", null).path("id").asText();
    // Admin deletes alice.
    expect(200, admin, HttpMethod.DELETE, CONTROL + "/scim2/Users/" + aliceId, null);
    // The recipient then gets a 404 for the table.
    expect(404, token, HttpMethod.GET, orders, null);
  }

  /** What UC's request log records while {@code request} runs. */
  private static List<String> requestLog(Runnable request) {
    // ArmeriaServerBuilder's request logger.
    Logger logger = (Logger) LogManager.getLogger("io.unitycatalog.server.request");
    RequestLogAppender appender = new RequestLogAppender();
    Level previous = logger.getLevel();
    // The test JVM may not find the Log4j config and fall back to ERROR.
    Configurator.setLevel(logger.getName(), Level.INFO);
    appender.start();
    logger.addAppender(appender);
    try {
      request.run();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
      Configurator.setLevel(logger.getName(), previous);
    }
    return appender.lines;
  }

  private static final class RequestLogAppender extends AbstractAppender {

    private final List<String> lines = new CopyOnWriteArrayList<>();

    private RequestLogAppender() {
      super(
          "OpenSharingEmbeddedTest",
          null,
          null,
          true,
          org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      lines.add(event.getMessage().getFormattedMessage());
    }
  }

  private void rawSemicolonIsRejectedBeforeAuthentication() throws Exception {
    JsonNode acme = aliceSharesOrdersWithAcme();
    String activation = URI.create(acme.path("activationUrl").asText()).getPath();
    String token = expect(200, null, HttpMethod.GET, activation, null).path("bearerToken").asText();

    // Without the check, the recipient would read the tables of share "sales".
    String recipientPath = PROTOCOL + "/shares/sales%s/schemas/sales/tables";
    JsonNode recipientError = expectRawSemicolonRejected(token, recipientPath.formatted(";x"));
    assertThat(recipientError.path("errorCode").asText()).isEqualTo("INVALID_PARAMETER_VALUE");
    assertThat(recipientError.has("error_code")).isFalse();
    // Armeria's client would send the %3B as a raw semicolon.
    ServerConfig recipientConfig = new ServerConfig(serverConfig.getServerUrl(), token);
    assertThat(TestUtils.sendRawGet(recipientConfig, recipientPath.formatted("%3Bx")).statusCode())
        .isEqualTo(404);

    // A caller with no token, and one with no access, get the same error, not a 401 or 403.
    String table = UC + "/tables/main.sales.orders";
    revoke("table", "main.sales.orders", "SELECT");
    expect(401, null, HttpMethod.GET, table, null);
    expect(403, alice, HttpMethod.GET, table, null);
    assertThat(expectRawSemicolonRejected(null, table + ";x").path("error_code").asText())
        .isEqualTo("INVALID_ARGUMENT");
    expectRawSemicolonRejected(alice, table + ";x");

    // An unknown provider route gets OpenSharing's format too.
    JsonNode providerError = expectRawSemicolonRejected(token, PROVIDER + "/no-such-route;x");
    assertThat(providerError.path("errorCode").asText()).isEqualTo("INVALID_PARAMETER_VALUE");
    assertThat(providerError.has("error_code")).isFalse();

    // Both Iceberg REST catalogs answer with an Iceberg error document, even for an unknown route.
    for (String path :
        List.of(
            PROTOCOL + "/iceberg/v1/shares/sales;x/namespaces/sales/tables",
            PROTOCOL + "/iceberg/no-such-route;x",
            UC + "/iceberg/v1/catalogs/main;x/namespaces",
            UC + "/iceberg/no-such-route;x")) {
      JsonNode error = expect(400, token, HttpMethod.GET, path, null).path("error");
      assertThat(error.path("message").asText()).as(path).isEqualTo(RAW_SEMICOLON_MESSAGE);
      assertThat(error.path("type").asText()).as(path).isEqualTo("BadRequestException");
      assertThat(error.path("code").asInt()).as(path).isEqualTo(400);
    }
  }

  private JsonNode expectRawSemicolonRejected(String token, String path) {
    JsonNode error = expect(400, token, HttpMethod.GET, path, null);
    assertThat(error.path("message").asText()).as(path).isEqualTo(RAW_SEMICOLON_MESSAGE);
    return error;
  }

  /** Alice, given the privileges to, shares main.sales.orders as sales.orders with acme. */
  private JsonNode aliceSharesOrdersWithAcme() {
    grant("metastore", "metastore", "CREATE SHARE");
    grant("metastore", "metastore", "CREATE RECIPIENT");
    grant("catalog", "main", "USE CATALOG");
    grant("schema", "main.sales", "USE SCHEMA");
    grant("table", "main.sales.orders", "SELECT");
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", share("sales"));
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales", ADD_ORDERS);
    JsonNode acme =
        expect(201, alice, HttpMethod.POST, PROVIDER + "/recipients", recipient("acme"));
    expect(200, alice, HttpMethod.PATCH, PROVIDER + "/shares/sales/permissions", shareWith("acme"));
    return acme;
  }

  private static String share(String name) {
    return "{\"name\": \"" + name + "\"}";
  }

  private static String transfer(Object ownerId) {
    return "{\"ownerId\": \"" + ownerId + "\"}";
  }

  /** The email of the current scenario's user called {@code name}. */
  private String email(String name) {
    return name + started + "@example.com";
  }

  private String token(String email) {
    return securityContext.createAccessToken(email, Duration.ofHours(1));
  }

  /**
   * Expects OpenSharing and UC's authorizer to both name {@code owner} as the owner of the share or
   * recipient at {@code path}, so that of the users in {@code tokens}, keyed by id, only the owner
   * can change it.
   */
  private void expectOwner(String objectId, String path, String owner, Map<String, String> tokens) {
    assertThat(expect(200, admin, HttpMethod.GET, path, null).path("ownerId").asText())
        .isEqualTo(owner);
    assertThat(authorizerRecords(objectId)).containsExactly(owner + " OWNER");
    tokens.forEach(
        (id, token) -> {
          if (id.equals(owner)) {
            expect(200, token, HttpMethod.PATCH, path, COMMENT);
          } else {
            expectDenied(token, HttpMethod.PATCH, path, COMMENT);
          }
        });
  }

  /** Creates an ENABLED user and returns the id UC assigned it. */
  private String createEnabledUserReturningId(String email) throws IOException {
    AggregatedHttpResponse response =
        scim(
            HttpMethod.POST,
            "",
            "{\"displayName\": \"Test User\", \"emails\": [{\"value\": \""
                + email
                + "\", \"primary\": true}]}");
    assertThat(response.status().code()).isEqualTo(201);
    return JSON.readTree(response.contentUtf8()).path("id").asText();
  }

  /** Calls UC's SCIM API for users as the metastore owner. */
  private AggregatedHttpResponse scim(HttpMethod method, String path, String body) {
    RequestHeaders headers =
        RequestHeaders.builder(method, SCIM_USERS + path)
            .contentType(MediaType.JSON)
            .add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest")
            .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken())
            .build();
    return (body == null ? client.execute(headers) : client.execute(headers, HttpData.ofUtf8(body)))
        .aggregate()
        .join();
  }

  /** What UC's authorizer has stored about a resource: each principal's id and its privilege. */
  private List<String> authorizerRecords(String resourceId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session
          .createNativeQuery(
              "SELECT concat(v0, ' ', v2) FROM casbin_rule WHERE ptype = 'p' AND v1 = :resource",
              String.class)
          .setParameter("resource", resourceId)
          .getResultList();
    }
  }

  /** A share permissions change that grants SELECT to each of {@code recipients}. */
  private static String shareWith(String... recipients) {
    return Arrays.stream(recipients)
        .map("{\"recipientName\": \"%s\", \"add\": [\"SELECT\"]}"::formatted)
        .collect(Collectors.joining(", ", "{\"changes\": [", "]}"));
  }

  /** A share permissions change that revokes SELECT from {@code recipient}. */
  private static String unshareWith(String recipient) {
    return "{\"changes\": [{\"recipientName\": \"%s\", \"remove\": [\"SELECT\"]}]}"
        .formatted(recipient);
  }

  /** The names of the recipients a share is granted to, read as alice from its permissions. */
  private List<String> grantedTo(String permissionsPath) {
    return grantedTo(alice, permissionsPath);
  }

  private List<String> grantedTo(String token, String permissionsPath) {
    List<String> recipients = new ArrayList<>();
    expect(200, token, HttpMethod.GET, permissionsPath, null)
        .path("items")
        .forEach(item -> recipients.add(item.path("recipientName").asText()));
    return recipients;
  }

  /** An activation link is under the public URL, whose trailing slash is not doubled. */
  private static void assertActivationUrl(JsonNode issued) {
    String link = issued.path("activationUrl").asText();
    assertThat(link).startsWith(PUBLIC_URL + "/api/");
    assertThat(link.substring(PUBLIC_URL.length())).doesNotContain("//");
  }

  private static String recipient(String name) {
    return "{\"name\": \""
        + name
        + "\", \"authenticationType\": \"TOKEN\", \"tokenExpirationDays\": 1}";
  }

  private void grant(String securableType, String fullName, String privilege) {
    permissions(securableType, fullName, "add", privilege);
  }

  private void revoke(String securableType, String fullName, String privilege) {
    permissions(securableType, fullName, "remove", privilege);
  }

  private void permissions(String securableType, String fullName, String change, String privilege) {
    permissions(aliceEmail, securableType, fullName, change, privilege);
  }

  private void permissions(
      String principal, String securableType, String fullName, String change, String privilege) {
    expect(
        200,
        admin,
        HttpMethod.PATCH,
        UC + "/permissions/" + securableType + "/" + fullName,
        "{\"changes\": [{\"principal\": \"%s\", \"%s\": [\"%s\"]}]}"
            .formatted(principal, change, privilege));
  }

  /** Expects UC to deny a request by its method's expression, before OpenSharing sees it. */
  private void expectDenied(String token, HttpMethod method, String path, String body) {
    assertThat(expect(403, token, method, path, body).path("message").asText())
        .as("%s %s", method, path)
        .isEqualTo("Access denied.");
  }

  private JsonNode expect(int status, String token, HttpMethod method, String path, String body) {
    AggregatedHttpResponse response = call(token, method, path, body);
    assertThat(response.status().code())
        .as("%s %s: %s", method, path, response.contentUtf8())
        .isEqualTo(status);
    try {
      return response.content().isEmpty()
          ? JSON.createObjectNode()
          : JSON.readTree(response.contentUtf8());
    } catch (IOException e) {
      return fail(method + " " + path + " returned " + response.contentUtf8(), e);
    }
  }

  private AggregatedHttpResponse call(String token, HttpMethod method, String path, String body) {
    return send(token, method, path, body).join();
  }

  /** Sends a request without waiting for its response. */
  private CompletableFuture<AggregatedHttpResponse> send(
      String token, HttpMethod method, String path, String body) {
    RequestHeadersBuilder headers = RequestHeaders.builder(method, path);
    if (token != null) {
      headers.add(HttpHeaderNames.AUTHORIZATION, "Bearer " + token);
    }
    if (body == null) {
      return client.execute(headers.build()).aggregate();
    }
    headers.contentType(MediaType.JSON);
    return client.execute(headers.build(), HttpData.ofUtf8(body)).aggregate();
  }

  private static List<String> names(JsonNode page) {
    List<String> names = new ArrayList<>();
    page.path("items").forEach(item -> names.add(item.path("name").asText()));
    return names;
  }
}
