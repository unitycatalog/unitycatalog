package io.unitycatalog.server.service.credential.azure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AzureServicePrincipalRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class AzureCredentialVendorTest {

  private static final Instant T0 = Instant.parse("2026-06-01T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);
  private static final String TEST_UDK_VALUE =
      Base64.getEncoder()
          .encodeToString("vendor-test-user-delegation-key1".getBytes(StandardCharsets.UTF_8));

  /** Custom generator plugin used to verify plugin instantiation count and non-standard hosts. */
  public static class CountingCustomGenerator implements AzureCredentialGenerator {
    static final AtomicInteger INSTANCES = new AtomicInteger();
    private final int instanceId;

    public CountingCustomGenerator(ADLSStorageConfig config) {
      this.instanceId = INSTANCES.incrementAndGet();
    }

    @Override
    public AzureCredential generate(CredentialContext ctx) {
      return AzureCredential.builder()
          .sasToken("custom-" + instanceId)
          .expirationTimeInEpochMillis(99999L)
          .build();
    }
  }

  private static CredentialContext context(String url) {
    return CredentialContext.create(
        NormalizedURL.from(url), CredentialContext.READ_ONLY, Optional.empty());
  }

  @Test
  void testSharedHttpClientCreatedLazilyOnceAndClosedByCloudCredentialVendor() throws Exception {
    ServerProperties props = mock(ServerProperties.class);
    when(props.getAdlsConfigurations())
        .thenReturn(
            Map.of(
                "acct1",
                ADLSStorageConfig.builder()
                    .storageAccountName("acct1")
                    .tenantId("t1")
                    .clientId("c1")
                    .clientSecret("s1")
                    .testMode(false)
                    .build(),
                "acct2",
                ADLSStorageConfig.builder()
                    .storageAccountName("acct2")
                    .tenantId("t2")
                    .clientId("c2")
                    .clientSecret("s2")
                    .testMode(false)
                    .build(),
                "testacct",
                ADLSStorageConfig.builder()
                    .storageAccountName("testacct")
                    .tenantId("t")
                    .clientId("c")
                    .clientSecret("s")
                    .testMode(true)
                    .build()));

    AtomicInteger createdCount = new AtomicInteger();
    AutoCloseable closeHook = mock(AutoCloseable.class);
    StubAzureHttpClient stubAzure = new StubAzureHttpClient();

    AzureCredentialVendor azureVendor =
        new AzureCredentialVendor(
            props,
            () -> {
              createdCount.incrementAndGet();
              return new AzureCredentialVendor.SharedHttpClient(stubAzure.httpClient(), closeHook);
            },
            FIXED_CLOCK);

    // Constructing the vendor or vending testMode credentials does not allocate an HTTP client.
    assertThat(createdCount.get()).isZero();
    AzureCredential testCred =
        azureVendor.vendAzureCredential(context("abfss://c@testacct.dfs.core.windows.net/table"));
    assertThat(testCred.getSasToken()).isEqualTo("t/c/s");
    assertThat(createdCount.get()).isZero();

    // Vending against two real storage accounts creates only a single shared HTTP client,
    // authenticates against Azure Public Entra for each account's tenant, requests a UDK from
    // each account's DFS host, and returns valid directory-scoped SAS credentials.
    AzureCredential cred1 =
        azureVendor.vendAzureCredential(context("abfss://c@acct1.dfs.core.windows.net/table"));
    AzureCredential cred2 =
        azureVendor.vendAzureCredential(context("abfss://c@acct2.dfs.core.windows.net/table"));

    long expectedExpiryMs = T0.plus(Duration.ofMinutes(50)).toEpochMilli();
    assertThat(parseSasParams(cred1.getSasToken()))
        .containsEntry("skoid", "oid-acct1")
        .containsEntry("sp", "rl")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "1")
        .containsEntry("spr", "https")
        .containsKey("sig");
    assertThat(cred1.getExpirationTimeInEpochMillis()).isEqualTo(expectedExpiryMs);

    assertThat(parseSasParams(cred2.getSasToken()))
        .containsEntry("skoid", "oid-acct2")
        .containsEntry("sp", "rl")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "1")
        .containsEntry("spr", "https")
        .containsKey("sig");
    assertThat(cred2.getExpirationTimeInEpochMillis()).isEqualTo(expectedExpiryMs);

    assertThat(stubAzure.entraAuthorityHosts)
        .containsExactly("login.microsoftonline.com", "login.microsoftonline.com");
    assertThat(stubAzure.entraTokenPaths)
        .containsExactly("/t1/oauth2/v2.0/token", "/t2/oauth2/v2.0/token");
    // DataLakeServiceClient.getUserDelegationKey targets each account's Blob REST endpoint.
    assertThat(stubAzure.storageHosts)
        .containsExactly("acct1.blob.core.windows.net", "acct2.blob.core.windows.net");
    assertThat(createdCount.get()).isEqualTo(1);

    // Closing CloudCredentialVendor closes AzureCredentialVendor even if AWS close throws.
    AwsCredentialVendor failingAwsVendor = mock(AwsCredentialVendor.class);
    doThrow(new RuntimeException("aws close failed")).when(failingAwsVendor).close();
    CloudCredentialVendor cloudVendor =
        new CloudCredentialVendor(failingAwsVendor, azureVendor, null);
    verify(closeHook, never()).close();
    assertThatThrownBy(cloudVendor::close).hasMessage("aws close failed");
    verify(closeHook, times(1)).close();

    // Closing a second time is a safe no-op for Azure.
    azureVendor.close();
    verify(closeHook, times(1)).close();
  }

  @Test
  void testClosedVendorRejectsVendsWithUnavailableAndBuildsNoHttpClient() {
    ServerProperties props = mock(ServerProperties.class);
    when(props.getAdlsConfigurations())
        .thenReturn(
            Map.of(
                "acct1",
                ADLSStorageConfig.builder()
                    .storageAccountName("acct1")
                    .tenantId("t1")
                    .clientId("c1")
                    .clientSecret("s1")
                    .testMode(false)
                    .build()));

    AtomicInteger createdCount = new AtomicInteger();
    AzureCredentialVendor azureVendor =
        new AzureCredentialVendor(
            props,
            () -> {
              createdCount.incrementAndGet();
              return new AzureCredentialVendor.SharedHttpClient(
                  mock(HttpClient.class), mock(AutoCloseable.class));
            },
            Clock.systemUTC());

    azureVendor.close();

    assertThatThrownBy(
            () ->
                azureVendor.vendAzureCredential(
                    context("abfss://c@acct1.dfs.core.windows.net/table")))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE);
              assertThat(e.getErrorMessage()).isEqualTo("The server is shutting down.");
            });
    assertThat(createdCount.get()).isZero();
  }

  @Test
  void testTestModeAndCustomPluginAcceptNonStandardLocationsWhileDatalakeRejectsThem() {
    CountingCustomGenerator.INSTANCES.set(0);
    ServerProperties props = mock(ServerProperties.class);
    when(props.getAdlsConfigurations())
        .thenReturn(
            Map.of(
                "test-bucket0",
                ADLSStorageConfig.builder()
                    .storageAccountName("test-bucket0")
                    .tenantId("t")
                    .clientId("c")
                    .clientSecret("s")
                    .testMode(true)
                    .build(),
                "onelake",
                ADLSStorageConfig.builder()
                    .storageAccountName("onelake")
                    .tenantId("t")
                    .clientId("c")
                    .clientSecret("s")
                    .credentialGenerator(CountingCustomGenerator.class.getName())
                    .build(),
                "realacct",
                ADLSStorageConfig.builder()
                    .storageAccountName("realacct")
                    .tenantId("t")
                    .clientId("c")
                    .clientSecret("s")
                    .testMode(false)
                    .build()));

    AtomicInteger httpCreated = new AtomicInteger();
    try (AzureCredentialVendor vendor =
        new AzureCredentialVendor(
            props,
            () -> {
              httpCreated.incrementAndGet();
              return new AzureCredentialVendor.SharedHttpClient(
                  mock(HttpClient.class), mock(AutoCloseable.class));
            },
            Clock.systemUTC())) {
      // Test mode accepts container-less and non-DFS locations.
      AzureCredential testCred = vendor.vendAzureCredential(context("abfs://test-bucket0/table"));
      assertThat(testCred.getSasToken()).isEqualTo("t/c/s");

      // Custom plugin accepts OneLake / DNS-zone / container-less locations.
      AzureCredential pluginCred =
          vendor.vendAzureCredential(
              context("abfss://workspace@onelake.dfs.fabric.microsoft.com/lakehouse"));
      assertThat(pluginCred.getSasToken()).isEqualTo("custom-1");

      // Built-in Datalake path rejects sovereign clouds, non-DFS, mixed-case, and non-ASCII hosts
      // before allocating an HTTP client.
      for (String invalidUrl :
          new String[] {
            "abfss://c@realacct.attacker.com/table",
            "abfss://c@realacct.dfs.core.usgovcloudapi.net/table",
            "abfss://c@realacct.dfs.core.chinacloudapi.cn/table",
            "abfss://c@realacct.DFS.CORE.WINDOWS.NET/table"
          }) {
        assertThatThrownBy(() -> vendor.vendAzureCredential(context(invalidUrl)))
            .as("URL: %s", invalidUrl)
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
      }
      assertThat(httpCreated.get()).isZero();
    }
  }

  @Test
  void testCustomPluginsScopedPerStorageBaseWhileDatalakeSharesGeneratorPerAccount() {
    CountingCustomGenerator.INSTANCES.set(0);
    ServerProperties props = mock(ServerProperties.class);
    when(props.getAdlsConfigurations())
        .thenReturn(
            Map.of(
                "customacct",
                ADLSStorageConfig.builder()
                    .storageAccountName("customacct")
                    .tenantId("t")
                    .clientId("c")
                    .clientSecret("s")
                    .credentialGenerator(CountingCustomGenerator.class.getName())
                    .build(),
                "realacct",
                ADLSStorageConfig.builder()
                    .storageAccountName("realacct")
                    .tenantId("tenant-1")
                    .clientId("client-share-test")
                    .clientSecret("secret-1")
                    .testMode(false)
                    .build()));

    StubAzureHttpClient stubAzure = new StubAzureHttpClient();

    try (AzureCredentialVendor vendor =
        new AzureCredentialVendor(
            props,
            () ->
                new AzureCredentialVendor.SharedHttpClient(
                    stubAzure.httpClient(), mock(AutoCloseable.class)),
            FIXED_CLOCK)) {
      // Custom plugins remain scoped per storageBase (each container gets its own instance,
      // while repeated calls to the same container reuse it).
      AzureCredential c1First =
          vendor.vendAzureCredential(context("abfss://c1@customacct.dfs.core.windows.net/t1"));
      AzureCredential c1Second =
          vendor.vendAzureCredential(context("abfss://c1@customacct.dfs.core.windows.net/t2"));
      AzureCredential c2First =
          vendor.vendAzureCredential(context("abfss://c2@customacct.dfs.core.windows.net/t1"));

      assertThat(c1First.getSasToken()).isEqualTo("custom-1");
      assertThat(c1Second.getSasToken()).isEqualTo("custom-1");
      assertThat(c2First.getSasToken()).isEqualTo("custom-2");
      assertThat(CountingCustomGenerator.INSTANCES.get()).isEqualTo(2);

      // Built-in DatalakeCredentialGenerator shares one instance (and MSAL token + UDK caches)
      // across containers of the same account, while rejecting mixed-case hosts.
      for (String url :
          new String[] {
            "abfss://c1@realacct.dfs.core.windows.net/t1",
            "abfss://c2@realacct.dfs.core.windows.net/t2"
          }) {
        AzureCredential cred = vendor.vendAzureCredential(context(url));
        assertThat(parseSasParams(cred.getSasToken()))
            .containsEntry("skoid", "oid-realacct")
            .containsEntry("sp", "rl")
            .containsKey("sig");
      }
      assertThatThrownBy(
              () ->
                  vendor.vendAzureCredential(
                      context("abfss://c2@realacct.DFS.CORE.WINDOWS.NET/t3")))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
      assertThat(stubAzure.entraAuthorityHosts).containsExactly("login.microsoftonline.com");
      assertThat(stubAzure.entraTokenPaths).containsExactly("/tenant-1/oauth2/v2.0/token");
      assertThat(stubAzure.storageHosts).containsExactly("realacct.blob.core.windows.net");
    }
  }

  @Test
  void testStoredAzureServicePrincipalReturnsUnimplementedWithoutFallingBackToAdlsConfig() {
    EncryptedCredentialSecretStore secretStore =
        new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));
    CredentialDAO sp =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("sp1")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("tenant-db-1")
                        .applicationId("client-db-1")
                        .clientSecret("secret-db-1")),
            "caller",
            secretStore);

    ServerProperties props = mock(ServerProperties.class);
    when(props.getAdlsConfigurations())
        .thenReturn(
            Map.of(
                "realacct",
                ADLSStorageConfig.builder()
                    .storageAccountName("realacct")
                    .tenantId("tenant-static")
                    .clientId("client-static")
                    .clientSecret("secret-static")
                    .testMode(false)
                    .build()));

    StubAzureHttpClient stubAzure = new StubAzureHttpClient();
    try (AzureCredentialVendor vendor =
        new AzureCredentialVendor(
            props,
            () -> new AzureCredentialVendor.SharedHttpClient(stubAzure.httpClient(), null),
            FIXED_CLOCK)) {
      // Without a stored credential, static adls.* configuration succeeds.
      AzureCredential staticCred =
          vendor.vendAzureCredential(context("abfss://c1@realacct.dfs.core.windows.net/t1"));
      assertThat(staticCred.getSasToken()).isNotBlank();

      // With a stored Azure service principal, vending fails with UNIMPLEMENTED instead of
      // falling back to static adls.* configuration.
      assertThatThrownBy(
              () ->
                  vendor.vendAzureCredential(
                      CredentialContext.create(
                          NormalizedURL.from("abfss://c1@realacct.dfs.core.windows.net/t1"),
                          CredentialContext.READ_ONLY,
                          Optional.of(sp))))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNIMPLEMENTED));
    }
  }

  private static Map<String, String> parseSasParams(String sasToken) {
    Map<String, String> params = new LinkedHashMap<>();
    for (String pair : sasToken.split("&")) {
      int idx = pair.indexOf('=');
      String key = URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8);
      String value = URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8);
      params.put(key, value);
    }
    return params;
  }

  /** Controlled stub Azure HTTP client serving Entra discovery, OAuth tokens, and UDK XML. */
  private static final class StubAzureHttpClient {
    final List<String> entraAuthorityHosts = new CopyOnWriteArrayList<>();
    final List<String> entraTokenPaths = new CopyOnWriteArrayList<>();
    final List<String> storageHosts = new CopyOnWriteArrayList<>();

    HttpClient httpClient() {
      return request -> {
        String host = request.getUrl().getHost();
        String path = request.getUrl().getPath();
        if (path.contains("/discovery/instance")) {
          String discoveryJson =
              "{\"tenant_discovery_endpoint\":"
                  + "\"https://login.microsoftonline.com/common/v2.0/.well-known/openid-configuration\","
                  + "\"api-version\":\"1.1\","
                  + "\"metadata\":[{\"preferred_network\":\"login.microsoftonline.com\","
                  + "\"preferred_cache\":\"login.windows.net\","
                  + "\"aliases\":[\"login.microsoftonline.com\",\"login.windows.net\"]}]}";
          return Mono.just(mockHttpResponse(request, 200, "application/json", discoveryJson));
        }
        if (path.contains("/oauth2/v2.0/token")) {
          entraAuthorityHosts.add(host);
          entraTokenPaths.add(path);
          return Mono.just(
              mockHttpResponse(
                  request,
                  200,
                  "application/json",
                  "{\"token_type\":\"Bearer\",\"expires_in\":3600,\"access_token\":\"tok\"}"));
        }
        storageHosts.add(host);
        String accountName = host.substring(0, host.indexOf('.'));
        String udkXml =
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
                + "<UserDelegationKey>"
                + "<SignedOid>oid-"
                + accountName
                + "</SignedOid>"
                + "<SignedTid>tenant-1</SignedTid>"
                + "<SignedStart>2026-06-01T11:50:00Z</SignedStart>"
                + "<SignedExpiry>2026-06-01T13:50:00Z</SignedExpiry>"
                + "<SignedService>b</SignedService>"
                + "<SignedVersion>2020-02-10</SignedVersion>"
                + "<Value>"
                + TEST_UDK_VALUE
                + "</Value>"
                + "</UserDelegationKey>";
        return Mono.just(mockHttpResponse(request, 200, "application/xml", udkXml));
      };
    }
  }

  private static HttpResponse mockHttpResponse(
      HttpRequest request, int statusCode, String contentType, String body) {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    HttpHeaders headers = new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, contentType);
    return new HttpResponse(request) {
      @Override
      public int getStatusCode() {
        return statusCode;
      }

      @Override
      @SuppressWarnings("deprecation")
      public String getHeaderValue(String name) {
        return headers.getValue(HttpHeaderName.fromString(name));
      }

      @Override
      public HttpHeaders getHeaders() {
        return headers;
      }

      @Override
      public Flux<ByteBuffer> getBody() {
        return Flux.just(ByteBuffer.wrap(bytes));
      }

      @Override
      public Mono<byte[]> getBodyAsByteArray() {
        return Mono.just(bytes);
      }

      @Override
      public Mono<String> getBodyAsString() {
        return Mono.just(body);
      }

      @Override
      public Mono<String> getBodyAsString(Charset charset) {
        return Mono.just(new String(bytes, charset));
      }
    };
  }
}
