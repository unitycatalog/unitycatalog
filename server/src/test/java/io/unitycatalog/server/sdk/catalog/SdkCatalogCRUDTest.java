package io.unitycatalog.server.sdk.catalog;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.RequestHeaders;
import io.unitycatalog.client.model.CatalogInfo;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.BaseCatalogCRUDTest;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class SdkCatalogCRUDTest extends BaseCatalogCRUDTest {

  private static final String CATALOGS_PATH = "/api/2.1/unity-catalog/catalogs";

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Test
  public void testLosingARaceToTheSameNameIsAlreadyExists() throws Exception {
    assertLosesNameRace(
        CatalogInfoDAO.class,
        session ->
            session.persist(CatalogInfoDAO.builder().id(UUID.randomUUID()).name("raced").build()),
        () -> catalogOperations.createCatalog(new CreateCatalog().name("raced")),
        ErrorCode.CATALOG_ALREADY_EXISTS);

    CatalogInfo first = catalogOperations.createCatalog(new CreateCatalog().name("first"));
    catalogOperations.createCatalog(new CreateCatalog().name("second"));
    assertLosesNameRace(
        CatalogInfoDAO.class,
        session ->
            TestDatabase.setColumn(
                session, CatalogInfoDAO.class, UUID.fromString(first.getId()), "name", "renamed"),
        () -> catalogOperations.updateCatalog("second", new UpdateCatalog().newName("renamed")),
        ErrorCode.CATALOG_ALREADY_EXISTS);
  }

  @Test
  public void testLosingARenameRaceWithPropertiesIsAlreadyExists() throws Exception {
    CatalogInfo first = catalogOperations.createCatalog(new CreateCatalog().name("first"));
    catalogOperations.createCatalog(new CreateCatalog().name("second"));
    assertLosesNameRace(
        CatalogInfoDAO.class,
        session ->
            TestDatabase.setColumn(
                session, CatalogInfoDAO.class, UUID.fromString(first.getId()), "name", "renamed"),
        () ->
            catalogOperations.updateCatalog(
                "second", new UpdateCatalog().newName("renamed").properties(Map.of("k", "v"))),
        ErrorCode.CATALOG_ALREADY_EXISTS);
  }

  @Test
  public void testNamesAreLowercasedWhateverTheBodyLooksLike() throws Exception {
    WebClient client = WebClient.of(serverConfig.getServerUrl());
    // The mapper binds the first value and ignores what follows it; a number is read as text. A
    // property name of 30,000 two-byte characters is under the mapper's length limit, which counts
    // characters, though it is 60,000 bytes.
    for (String body :
        List.of(
            "{\"name\":\"Foo1\"} ]",
            "{\"name\":\"Foo2\"}x",
            "{\"name\":1E5}",
            "{\"" + "é".repeat(30_000) + "\":1,\"name\":\"Foo3\"}")) {
      assertThat(
              post(client, "application/json", body.getBytes(StandardCharsets.UTF_8))
                  .status()
                  .code())
          .as(body)
          .isEqualTo(200);
    }
    assertThat(catalogOperations.listCatalogs(Optional.empty()))
        .extracting(CatalogInfo::getName)
        .containsExactlyInAnyOrder("foo1", "foo2", "1e5", "foo3");

    // JSON that is not UTF-8 is refused, as the mapper decodes it by the charset it declares.
    AggregatedHttpResponse utf16 =
        post(
            client,
            "application/json; charset=utf-16",
            "{\"name\":\"Bar\"}".getBytes(StandardCharsets.UTF_16));
    assertThat(utf16.status().code()).isEqualTo(400);
    assertThat(new ObjectMapper().readTree(utf16.contentUtf8()).get("error_code").asText())
        .isEqualTo("INVALID_ARGUMENT");
    assertThat(catalogOperations.listCatalogs(Optional.empty())).hasSize(4);

    // Invalid UTF-8 before the name is refused: the mapper would replace it and bind the name.
    String key = "{\"comment\":\"";
    String tail = "\",\"name\":\"MixA\"}";
    for (byte[] body :
        List.of(
            malformed(key, new byte[] {(byte) 0xFF}, tail),
            malformed(key, new byte[] {(byte) 0x80}, tail),
            malformed(key, new byte[] {(byte) 0xC3}, tail),
            malformed("{\"", new byte[] {(byte) 0xFF}, "\":\"x\",\"name\":\"MixA\"}"))) {
      AggregatedHttpResponse malformed = post(client, "application/json", body);
      assertThat(malformed.status().code()).isEqualTo(400);
      assertThat(new ObjectMapper().readTree(malformed.contentUtf8()).get("error_code").asText())
          .isEqualTo("INVALID_ARGUMENT");
    }
    assertThat(catalogOperations.listCatalogs(Optional.empty())).hasSize(4);

    // A non-ASCII catalog name, which 0.1.0 allowed, lower-cased by its schema step, is found by
    // an escaped upper-case name in a body that declares an ASCII charset.
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                session.persist(
                    CatalogInfoDAO.builder()
                        .id(UUID.randomUUID())
                        .name("café")
                        .createdAt(new Date())
                        .build()));
    for (String charset : List.of("us-ascii", "iso-8859-1")) {
      String body = "{\"name\":\"s_" + charset.charAt(0) + "\",\"catalog_name\":\"CAF\\u00C9\"}";
      AggregatedHttpResponse created =
          post(
              client,
              "/api/2.1/unity-catalog/schemas",
              "application/json; charset=" + charset,
              body.getBytes(StandardCharsets.US_ASCII));
      assertThat(created.status().code()).as(charset + " " + created.contentUtf8()).isEqualTo(200);
      assertThat(new ObjectMapper().readTree(created.contentUtf8()).get("catalog_name").asText())
          .isEqualTo("café");
    }
  }

  private static byte[] malformed(String before, byte[] bad, String after) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(before.getBytes(StandardCharsets.UTF_8));
    out.writeBytes(bad);
    out.writeBytes(after.getBytes(StandardCharsets.UTF_8));
    return out.toByteArray();
  }

  private static AggregatedHttpResponse post(WebClient client, String contentType, byte[] body) {
    return post(client, "/api/2.1/unity-catalog/catalogs", contentType, body);
  }

  private static AggregatedHttpResponse post(
      WebClient client, String path, String contentType, byte[] body) {
    return client
        .blocking()
        .execute(
            RequestHeaders.of(HttpMethod.POST, path, HttpHeaderNames.CONTENT_TYPE, contentType),
            body);
  }

  /** Properties the database cannot store are a 400 on create and update, and change nothing. */
  @Test
  public void testUnstorablePropertiesAreRejected() throws Exception {
    for (int i = 0; i < TestUtils.UNSTORABLE_PROPERTIES.size(); i++) {
      TestUtils.UnstorableProperties unstorable = TestUtils.UNSTORABLE_PROPERTIES.get(i);
      // A catalog per case, so the create of one case does not meet the catalog of another.
      String name = TestUtils.CATALOG_NAME + "_" + i;
      String create = "{\"name\":\"" + name + "\",\"properties\":" + unstorable.json() + "}";
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(serverConfig, "POST", CATALOGS_PATH, Optional.of(create)),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());

      catalogOperations.createCatalog(new CreateCatalog().name(name).properties(Map.of("a", "b")));
      TestUtils.assertHttpApiException(
          TestUtils.sendRaw(
              serverConfig,
              "PATCH",
              CATALOGS_PATH + "/" + name,
              Optional.of("{\"properties\":" + unstorable.json() + "}")),
          ErrorCode.INVALID_ARGUMENT,
          unstorable.message());
      assertThat(catalogOperations.getCatalog(name).getProperties()).isEqualTo(Map.of("a", "b"));
    }
  }
}
