package io.unitycatalog.server.sdk.delta;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Head;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.delta.api.DeltaConfigurationApi;
import io.unitycatalog.client.delta.model.DeltaCatalogConfig;
import io.unitycatalog.client.delta.model.DeltaErrorType;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.service.delta.DeltaApiService;
import io.unitycatalog.server.utils.TestUtils;
import java.lang.reflect.Method;
import java.net.http.HttpResponse;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class SdkDeltaConfigTest extends BaseServerTest {

  protected CatalogOperations catalogOperations;
  private DeltaConfigurationApi configApi;

  @BeforeEach
  public void setUp() {
    super.setUp();
    catalogOperations = new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
    configApi = new DeltaConfigurationApi(TestUtils.createApiClient(serverConfig));
    cleanUp();
    createCatalog();
  }

  private void cleanUp() {
    try {
      catalogOperations.deleteCatalog(TestUtils.CATALOG_NAME, Optional.of(true));
    } catch (Exception e) {
      // Ignore
    }
  }

  private void createCatalog() {
    try {
      catalogOperations.createCatalog(
          new CreateCatalog().name(TestUtils.CATALOG_NAME).comment("test"));
    } catch (ApiException e) {
      throw new RuntimeException("Failed to create test catalog", e);
    }
  }

  @Test
  public void testGetConfig() throws Exception {
    // Success: valid catalog returns endpoints and protocol version
    DeltaCatalogConfig config = configApi.getConfig(TestUtils.CATALOG_NAME, "1.0");
    assertThat(config.getEndpoints()).isNotEmpty();
    assertThat(config.getProtocolVersion()).isEqualTo("1.0");
    // Verify that the {catalog} placeholder has been resolved to the actual catalog name
    assertThat(config.getEndpoints())
        .anySatisfy(endpoint -> assertThat(endpoint).contains(TestUtils.CATALOG_NAME))
        .noneSatisfy(endpoint -> assertThat(endpoint).contains("{catalog}"));
    // The config advertises exactly the routes DeltaApiService serves, besides config itself.
    List<String> routes =
        Arrays.stream(DeltaApiService.class.getMethods())
            .flatMap(SdkDeltaConfigTest::routesOf)
            .filter(route -> !route.equals("GET /v1/config"))
            .toList();
    assertThat(config.getEndpoints())
        .containsExactlyInAnyOrderElementsOf(
            routes.stream()
                .map(route -> route.replace("{catalog}", TestUtils.CATALOG_NAME))
                .toList());

    // Error: missing catalog returns 400 with InvalidParameterValueException
    TestUtils.assertDeltaApiException(
        () -> configApi.getConfig("", "1.0"),
        DeltaErrorType.INVALID_PARAMETER_VALUE_EXCEPTION,
        "catalog");

    // Error: nonexistent catalog returns 404 with NoSuchCatalogException
    TestUtils.assertDeltaApiException(
        () -> configApi.getConfig("nonexistent", "1.0"),
        DeltaErrorType.NO_SUCH_CATALOG_EXCEPTION,
        "nonexistent");
  }

  @Test
  public void testRawSemicolonOnUnmatchedPathGetsErrorFormatOfItsApi() throws Exception {
    String deltaPath = "/api/2.1/unity-catalog/delta/";
    HttpResponse<String> response =
        TestUtils.sendRawGet(serverConfig, deltaPath + "v1/no-such-route;x");
    assertThat(response.statusCode()).isEqualTo(400);
    JsonNode error = new ObjectMapper().readTree(response.body()).path("error");
    assertThat(error.path("code").asInt()).isEqualTo(400);
    assertThat(error.path("type").asText())
        .isEqualTo(DeltaErrorType.INVALID_PARAMETER_VALUE_EXCEPTION.getValue());
    assertThat(error.path("message").asText()).contains("must be encoded as %3B");

    // The preview commits API next to it uses UC's format.
    TestUtils.assertHttpApiException(
        TestUtils.sendRawGet(serverConfig, deltaPath + "preview/no-such-route;x"),
        ErrorCode.INVALID_ARGUMENT,
        "must be encoded as %3B");
  }

  /** The {@code "METHOD /v1/..."} signatures a handler method is routed on. */
  private static Stream<String> routesOf(Method method) {
    return Stream.of(
            Optional.ofNullable(method.getAnnotation(Get.class)).map(a -> "GET " + a.value()),
            Optional.ofNullable(method.getAnnotation(Post.class)).map(a -> "POST " + a.value()),
            Optional.ofNullable(method.getAnnotation(Delete.class)).map(a -> "DELETE " + a.value()),
            Optional.ofNullable(method.getAnnotation(Head.class)).map(a -> "HEAD " + a.value()))
        .flatMap(Optional::stream)
        .map(route -> route.replaceFirst(" /delta/", " /"));
  }
}
