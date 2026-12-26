package io.unitycatalog.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.sun.net.httpserver.HttpServer;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.auth.TokenProvider;
import io.unitycatalog.client.auth.TokenProviderUtils;
import io.unitycatalog.client.retry.JitterDelayRetryPolicy;
import io.unitycatalog.client.retry.RetryPolicy;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

/**
 * Unit tests for {@link ApiClientBuilder}.
 *
 * <p>This test class verifies the builder pattern functionality, configuration validation, and
 * proper setup of ApiClient instances.
 */
public class ApiClientBuilderTest {

  private static final String TEST_URI = "http://localhost:8080";
  private static final String TEST_TOKEN = "test-token";

  @Test
  public void testBasicBuildAndUriConfiguration() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);

    // Test basic build with minimal configuration
    ApiClient client1 =
        ApiClientBuilder.create().uri(TEST_URI).tokenProvider(tokenProvider).build();
    assertThat(client1).isNotNull();
    assertThat(client1.getRequestInterceptor()).isNotNull();

    // Test URI with String parameter (different host and port)
    ApiClient client2 =
        ApiClientBuilder.create()
            .uri("https://example.com:9090")
            .tokenProvider(tokenProvider)
            .build();
    assertThat(client2).isNotNull();

    // Test URI with URI parameter
    ApiClient client3 =
        ApiClientBuilder.create()
            .uri(URI.create("https://catalog.example.com:8443"))
            .tokenProvider(tokenProvider)
            .build();
    assertThat(client3).isNotNull();

    // Test URI with custom path
    ApiClient client4 =
        ApiClientBuilder.create()
            .uri("http://localhost:8080/custom/path")
            .tokenProvider(tokenProvider)
            .build();
    assertThat(client4).isNotNull();

    // Test URI without explicit port
    ApiClient client5 =
        ApiClientBuilder.create().uri("https://example.com").tokenProvider(tokenProvider).build();
    assertThat(client5).isNotNull();

    // Verify multiple builds produce different instances
    ApiClientBuilder builder = ApiClientBuilder.create().uri(TEST_URI).tokenProvider(tokenProvider);
    assertThat(builder.build()).isNotSameAs(builder.build());
  }

  @Test
  public void testTokenProviderConfiguration() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);
    ApiClient client = ApiClientBuilder.create().uri(TEST_URI).tokenProvider(tokenProvider).build();

    assertThat(client.getRequestInterceptor()).isNotNull();

    // Verify Authorization header is set correctly
    HttpRequest.Builder mockRequestBuilder = mock(HttpRequest.Builder.class);
    client.getRequestInterceptor().accept(mockRequestBuilder);

    ArgumentCaptor<String> headerNameCaptor = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> headerValueCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockRequestBuilder, org.mockito.Mockito.atLeastOnce())
        .header(headerNameCaptor.capture(), headerValueCaptor.capture());

    assertThat(headerNameCaptor.getAllValues()).contains("Authorization");
    int authIndex = headerNameCaptor.getAllValues().indexOf("Authorization");
    assertThat(headerValueCaptor.getAllValues().get(authIndex)).isEqualTo("Bearer " + TEST_TOKEN);
  }

  @Test
  public void testAddAppVersionConfiguration() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);

    // Test that addAppVersion method works and returns builder for chaining
    ApiClientBuilder builder = ApiClientBuilder.create();
    ApiClientBuilder result =
        builder.uri(TEST_URI).tokenProvider(tokenProvider).addAppVersion("MyApp", "1.0.0");

    assertThat(result).isSameAs(builder);

    // Verify client builds successfully with app versions
    ApiClient client = result.addAppVersion("App2", "2.0").build();
    assertThat(client).isNotNull();
    assertThat(client.getRequestInterceptor()).isNotNull();

    // Note: Detailed User-Agent testing is in UserAgentTest
  }

  @Test
  public void testRetryPolicyConfiguration() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);

    // Test with custom retry policy
    RetryPolicy customRetryPolicy = JitterDelayRetryPolicy.builder().maxAttempts(10).build();
    ApiClient client1 =
        ApiClientBuilder.create()
            .uri(TEST_URI)
            .tokenProvider(tokenProvider)
            .retryPolicy(customRetryPolicy)
            .build();
    assertThat(client1).isNotNull();

    // Test with default retry policy (no explicit setting)
    ApiClient client2 =
        ApiClientBuilder.create().uri(TEST_URI).tokenProvider(tokenProvider).build();
    assertThat(client2).isNotNull();
  }

  @Test
  public void testValidationFailures() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);

    // Test missing URI
    assertThatThrownBy(() -> ApiClientBuilder.create().tokenProvider(tokenProvider).build())
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("unitycatalog uri cannot be null");

    // Test missing token provider
    assertThatThrownBy(() -> ApiClientBuilder.create().uri(TEST_URI).build())
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("unitycatalog token provider cannot be null");

    // Test null URI
    assertThatThrownBy(
            () -> ApiClientBuilder.create().uri((String) null).tokenProvider(tokenProvider).build())
        .isInstanceOf(NullPointerException.class);

    // Test null token provider
    assertThatThrownBy(() -> ApiClientBuilder.create().uri(TEST_URI).tokenProvider(null).build())
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("unitycatalog token provider cannot be null");
  }

  @Test
  public void testCompleteConfiguration() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);
    RetryPolicy retryPolicy = JitterDelayRetryPolicy.builder().maxAttempts(3).build();

    // Test that all builder components work together
    ApiClient client =
        ApiClientBuilder.create()
            .uri("https://unity-catalog.example.com:8443/api")
            .tokenProvider(tokenProvider)
            .addAppVersion("TestApp", "3.0.0")
            .retryPolicy(retryPolicy)
            .build();

    assertThat(client).isNotNull();
    assertThat(client.getRequestInterceptor()).isNotNull();

    // Verify base URI construction
    assertThat(client.getBaseUri())
        .isEqualTo("https://unity-catalog.example.com:8443/api/api/2.1/unity-catalog");

    // Note: Detailed User-Agent and token testing is in dedicated test classes
  }

  @Test
  public void testBaseUriConstruction() {
    TokenProvider tokenProvider = TokenProviderUtils.create(TEST_TOKEN);

    // Test base URI without path suffix
    URI uriNoSuffix = URI.create("https://localhost:8080");
    ApiClient clientNoSuffix =
        ApiClientBuilder.create().uri(uriNoSuffix).tokenProvider(tokenProvider).build();
    assertThat(clientNoSuffix.getBaseUri())
        .isEqualTo("https://localhost:8080/api/2.1/unity-catalog");

    // Test base URI with path suffix
    URI uriWithSuffix = URI.create("https://localhost:8080/path/to/uc");
    ApiClient clientWithSuffix =
        ApiClientBuilder.create().uri(uriWithSuffix).tokenProvider(tokenProvider).build();
    assertThat(clientWithSuffix.getBaseUri())
        .isEqualTo("https://localhost:8080/path/to/uc/api/2.1/unity-catalog");
  }

  @ParameterizedTest
  @CsvSource({
    "http://localhost:8080, http://localhost:8080/api/2.1/unity-catalog",
    "http://localhost:8080/, http://localhost:8080/api/2.1/unity-catalog",
    "http://localhost:8080/uc, http://localhost:8080/uc/api/2.1/unity-catalog",
    "http://localhost:8080/uc/, http://localhost:8080/uc/api/2.1/unity-catalog",
    "http://localhost:8080/uc//, http://localhost:8080/uc/api/2.1/unity-catalog",
    "http://localhost:8080/gateway/uc/, http://localhost:8080/gateway/uc/api/2.1/unity-catalog",
    "http://example.com/, http://example.com/api/2.1/unity-catalog",
    "http://example.com/uc/, http://example.com/uc/api/2.1/unity-catalog",
    "https://example.com, https://example.com/api/2.1/unity-catalog",
    "https://example.com/, https://example.com/api/2.1/unity-catalog",
    "https://example.com/uc, https://example.com/uc/api/2.1/unity-catalog",
    "https://example.com/uc/, https://example.com/uc/api/2.1/unity-catalog",
    "https://example.com:8443/, https://example.com:8443/api/2.1/unity-catalog",
    "https://example.com:8443/uc//, https://example.com:8443/uc/api/2.1/unity-catalog"
  })
  public void testBaseUriIgnoresTrailingSlashes(String uri, String expectedBaseUri) {
    ApiClient client =
        ApiClientBuilder.create()
            .uri(uri)
            .tokenProvider(TokenProviderUtils.create(TEST_TOKEN))
            .build();
    assertThat(client.getBaseUri()).isEqualTo(expectedBaseUri);
  }

  @Test
  public void testReusedBuilderKeepsEachClientsTokenProvider() {
    ApiClientBuilder builder = ApiClientBuilder.create().uri(TEST_URI);
    ApiClient alice = builder.tokenProvider(TokenProviderUtils.create("alice-token")).build();
    ApiClient bob = builder.tokenProvider(TokenProviderUtils.create("bob-token")).build();

    assertThat(sentHeaders(alice).allValues("Authorization")).containsExactly("Bearer alice-token");
    assertThat(sentHeaders(bob).allValues("Authorization")).containsExactly("Bearer bob-token");
  }

  @Test
  public void testReusedBuilderSendsEachHeaderOnce() {
    ApiClientBuilder builder =
        ApiClientBuilder.create()
            .uri(TEST_URI)
            .tokenProvider(TokenProviderUtils.create(TEST_TOKEN));
    ApiClient first = builder.build();
    ApiClient second = builder.build();

    for (ApiClient client : List.of(first, second)) {
      HttpHeaders headers = sentHeaders(client);
      assertThat(headers.allValues("Authorization")).containsExactly("Bearer " + TEST_TOKEN);
      assertThat(headers.allValues("User-Agent"))
          .singleElement()
          .asString()
          .startsWith("UnityCatalog-Java-Client/");
    }
  }

  @Test
  public void testBuilderChangesAfterBuildDoNotReachEarlierClients() {
    ApiClientBuilder builder =
        ApiClientBuilder.create()
            .uri(TEST_URI)
            .tokenProvider(TokenProviderUtils.create(TEST_TOKEN));
    ApiClient first = builder.build();
    ApiClient second =
        builder
            .addRequestInterceptor(request -> request.header("X-A", "1"))
            .addAppVersion("LaterApp", "2.0")
            .build();

    HttpHeaders firstHeaders = sentHeaders(first);
    assertThat(firstHeaders.allValues("X-A")).isEmpty();
    assertThat(firstHeaders.allValues("User-Agent"))
        .singleElement()
        .asString()
        .doesNotContain("LaterApp");

    HttpHeaders secondHeaders = sentHeaders(second);
    assertThat(secondHeaders.allValues("X-A")).containsExactly("1");
    assertThat(secondHeaders.allValues("User-Agent"))
        .singleElement()
        .asString()
        .contains("LaterApp/2.0");
  }

  @Test
  public void testCustomInterceptorsRunInOrderBeforeTheTokenIsRead() {
    List<String> calls = new ArrayList<>();
    ApiClient client =
        ApiClientBuilder.create()
            .uri(TEST_URI)
            .tokenProvider(rotatingTokenProvider(calls))
            .addRequestInterceptor(request -> calls.add("first"))
            .addRequestInterceptor(request -> calls.add("second"))
            .build();

    sentHeaders(client);

    assertThat(calls).containsExactly("first", "second", "token-1");
  }

  @Test
  public void testTokenIsReadForEachRequest() {
    ApiClient client =
        ApiClientBuilder.create()
            .uri(TEST_URI)
            .tokenProvider(rotatingTokenProvider(new ArrayList<>()))
            .build();

    assertThat(sentHeaders(client).allValues("Authorization")).containsExactly("Bearer token-1");
    assertThat(sentHeaders(client).allValues("Authorization")).containsExactly("Bearer token-2");
  }

  @ParameterizedTest
  @CsvSource({
    "http://localhost:8080, HTTP_1_1",
    "HTTP://localhost:8080, HTTP_1_1",
    "https://uc.example.com, HTTP_2",
    "HTTPS://uc.example.com, HTTP_2"
  })
  public void testHttpVersionByScheme(String uri, HttpClient.Version expected) {
    ApiClient client =
        ApiClientBuilder.create()
            .uri(uri)
            .tokenProvider(TokenProviderUtils.create(TEST_TOKEN))
            .build();
    assertThat(client.getHttpClient().version()).isEqualTo(expected);
  }

  @Test
  public void testPlainHttpRequestDoesNotAskForAnUpgrade() throws Exception {
    List<String> upgradeHeaders = new CopyOnWriteArrayList<>();
    HttpServer server =
        HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          upgradeHeaders.add(String.valueOf(exchange.getRequestHeaders().getFirst("Upgrade")));
          byte[] body = "{\"catalogs\":[]}".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    server.start();
    try {
      ApiClient client =
          ApiClientBuilder.create()
              .uri("http://127.0.0.1:" + server.getAddress().getPort())
              .tokenProvider(TokenProviderUtils.create(TEST_TOKEN))
              .build();
      new CatalogsApi(client).listCatalogs(null, null, /* includeBrowse= */ false);
    } finally {
      server.stop(0);
    }
    assertThat(upgradeHeaders).containsExactly("null");
  }

  private static HttpHeaders sentHeaders(ApiClient client) {
    HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(TEST_URI));
    client.getRequestInterceptor().accept(request);
    return request.build().headers();
  }

  /** Returns "token-1", "token-2", ... on successive calls and records each in {@code calls}. */
  private static TokenProvider rotatingTokenProvider(List<String> calls) {
    return new TokenProvider() {
      private int count = 0;

      @Override
      public void initialize(Map<String, String> configs) {}

      @Override
      public String accessToken() {
        count++;
        String token = "token-" + count;
        calls.add(token);
        return token;
      }

      @Override
      public Map<String, String> configs() {
        return Map.of();
      }
    };
  }
}
