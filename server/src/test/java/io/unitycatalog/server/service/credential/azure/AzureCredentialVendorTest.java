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
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class AzureCredentialVendorTest {

  private static final Instant T0 = Instant.parse("2026-06-01T12:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(T0, ZoneOffset.UTC);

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
    assertThat(StubAzureHttpClient.parseQueryParams(cred1.getSasToken()))
        .containsEntry("skoid", "oid-acct1")
        .containsEntry("sp", "rl")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "1")
        .containsEntry("spr", "https")
        .containsKey("sig");
    assertThat(cred1.getExpirationTimeInEpochMillis()).isEqualTo(expectedExpiryMs);

    assertThat(StubAzureHttpClient.parseQueryParams(cred2.getSasToken()))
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
        assertThat(StubAzureHttpClient.parseQueryParams(cred.getSasToken()))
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
  void testStoredAzureServicePrincipalVendingReusePrecedenceAndIsolation() {
    EncryptedCredentialSecretStore secretStore =
        new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));
    CredentialDAO sp1 =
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
    CredentialDAO sp2 =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("sp2")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("tenant-db-2")
                        .applicationId("client-db-2")
                        .clientSecret("secret-db-2")),
            "caller",
            secretStore);

    // Static adls.* config exists for the same account to verify stored credential precedence and
    // static fallback when no credentialDAO is present.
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
            secretStore,
            () -> new AzureCredentialVendor.SharedHttpClient(stubAzure.httpClient(), null),
            FIXED_CLOCK)) {
      // 1. Stored SP1 vends a real SAS token using tenant-db-1 (precedence over tenant-static).
      AzureCredential cred1 =
          vendor.vendAzureCredential(
              CredentialContext.create(
                  NormalizedURL.from("abfss://c1@realacct.dfs.core.windows.net/t1"),
                  CredentialContext.READ_ONLY,
                  Optional.of(sp1)));
      assertThat(StubAzureHttpClient.parseQueryParams(cred1.getSasToken()))
          .containsEntry("sp", "rl")
          .containsEntry("sr", "d")
          .containsEntry("spr", "https");
      assertThat(stubAzure.entraTokenPaths).containsExactly("/tenant-db-1/oauth2/v2.0/token");
      assertThat(stubAzure.storageHosts).containsExactly("realacct.blob.core.windows.net");

      // 2. Different container on the same account with the same SP1 reuses generator & cached UDK.
      AzureCredential cred1OtherContainer =
          vendor.vendAzureCredential(
              CredentialContext.create(
                  NormalizedURL.from("abfss://c2@realacct.dfs.core.windows.net/t2"),
                  CredentialContext.READ_WRITE,
                  Optional.of(sp1)));
      assertThat(StubAzureHttpClient.parseQueryParams(cred1OtherContainer.getSasToken()))
          .containsEntry("skoid", "oid-realacct")
          .containsEntry("sp", "rcwdlm")
          .containsEntry("sr", "d");
      assertThat(stubAzure.storageHosts).hasSize(1);

      // 3. Same SP1 on a second storage account gets its own generator and cached UDK, while both
      // accounts keep their cached delegation keys on subsequent vends.
      AzureCredential cred1OtherAccount =
          vendor.vendAzureCredential(
              CredentialContext.create(
                  NormalizedURL.from("abfss://c1@otheracct.dfs.core.windows.net/t1"),
                  CredentialContext.READ_ONLY,
                  Optional.of(sp1)));
      assertThat(StubAzureHttpClient.parseQueryParams(cred1OtherAccount.getSasToken()))
          .containsEntry("skoid", "oid-otheracct")
          .containsEntry("sp", "rl")
          .containsEntry("sr", "d");
      assertThat(stubAzure.storageHosts)
          .containsExactly("realacct.blob.core.windows.net", "otheracct.blob.core.windows.net");

      AzureCredential cred1RealAccountAgain =
          vendor.vendAzureCredential(
              CredentialContext.create(
                  NormalizedURL.from("abfss://c1@realacct.dfs.core.windows.net/t3"),
                  CredentialContext.READ_ONLY,
                  Optional.of(sp1)));
      AzureCredential cred1OtherAccountAgain =
          vendor.vendAzureCredential(
              CredentialContext.create(
                  NormalizedURL.from("abfss://c2@otheracct.dfs.core.windows.net/t2"),
                  CredentialContext.READ_ONLY,
                  Optional.of(sp1)));
      assertThat(StubAzureHttpClient.parseQueryParams(cred1RealAccountAgain.getSasToken()))
          .containsEntry("skoid", "oid-realacct");
      assertThat(StubAzureHttpClient.parseQueryParams(cred1OtherAccountAgain.getSasToken()))
          .containsEntry("skoid", "oid-otheracct");
      assertThat(stubAzure.storageHosts).hasSize(2);

      // 4. Different stored credential SP2 on the same account gets its own generator & UDK fetch.
      vendor.vendAzureCredential(
          CredentialContext.create(
              NormalizedURL.from("abfss://c1@realacct.dfs.core.windows.net/t1"),
              CredentialContext.READ_ONLY,
              Optional.of(sp2)));
      assertThat(stubAzure.entraTokenPaths)
          .containsExactly(
              "/tenant-db-1/oauth2/v2.0/token",
              "/tenant-db-1/oauth2/v2.0/token",
              "/tenant-db-2/oauth2/v2.0/token");
      assertThat(stubAzure.storageHosts).hasSize(3);

      // 5. Re-encrypting SP1 (same ID, new fingerprint) gets a fresh generator & UDK fetch.
      sp1.setAzureServicePrincipal(
          new AzureServicePrincipalRequest()
              .directoryId("tenant-db-1-rotated")
              .applicationId("client-db-1")
              .clientSecret("secret-db-1-rotated"),
          secretStore);
      vendor.vendAzureCredential(
          CredentialContext.create(
              NormalizedURL.from("abfss://c1@realacct.dfs.core.windows.net/t1"),
              CredentialContext.READ_ONLY,
              Optional.of(sp1)));
      assertThat(stubAzure.entraTokenPaths)
          .containsExactly(
              "/tenant-db-1/oauth2/v2.0/token",
              "/tenant-db-1/oauth2/v2.0/token",
              "/tenant-db-2/oauth2/v2.0/token",
              "/tenant-db-1-rotated/oauth2/v2.0/token");
      assertThat(stubAzure.storageHosts).hasSize(4);

      // 6. Fallback: empty credentialDAO uses static adls.* configuration.
      vendor.vendAzureCredential(context("abfss://c1@realacct.dfs.core.windows.net/t1"));
      assertThat(stubAzure.entraTokenPaths).contains("/tenant-static/oauth2/v2.0/token");
      assertThat(stubAzure.storageHosts).hasSize(5);
    }
  }

  @Test
  void testStoredAzureServicePrincipalErrorCases() {
    EncryptedCredentialSecretStore secretStore =
        new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));
    CredentialDAO sp =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("secret-sp-name")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("tenant-db")
                        .applicationId("client-db")
                        .clientSecret("super-secret-value")),
            "caller",
            secretStore);
    CredentialDAO awsRole =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("aws-role-name")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r")),
            "caller",
            secretStore);

    ServerProperties props = mock(ServerProperties.class);
    when(props.getAdlsConfigurations()).thenReturn(Map.of());
    AtomicInteger httpCreated = new AtomicInteger();

    // Vendor with missing encryption key cannot decrypt the stored secret and does not leak names.
    try (AzureCredentialVendor noKeyVendor =
        new AzureCredentialVendor(
            props,
            new EncryptedCredentialSecretStore(Optional.empty()),
            () -> {
              httpCreated.incrementAndGet();
              return new AzureCredentialVendor.SharedHttpClient(
                  new StubAzureHttpClient().httpClient(), null);
            },
            FIXED_CLOCK)) {
      // 1. Wrong credential type fails loudly without naming the credential.
      assertThatThrownBy(
              () ->
                  noKeyVendor.vendAzureCredential(
                      CredentialContext.create(
                          NormalizedURL.from("abfss://c@realacct.dfs.core.windows.net/t"),
                          CredentialContext.READ_ONLY,
                          Optional.of(awsRole))))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> {
                assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
                assertThat(e.getErrorMessage())
                    .contains("Contact the server administrator")
                    .doesNotContain("aws-role-name");
              });

      // 2. Invalid DFS host, non-HTTPS abfs:// scheme, and query/fragment URLs fail with
      // INVALID_ARGUMENT before decrypting the secret or allocating the HTTP client.
      for (String invalidUrl :
          new String[] {
            "abfss://c@realacct.blob.core.windows.net/t",
            "abfs://c@realacct.dfs.core.windows.net/t",
            "abfss://c@realacct.dfs.core.windows.net/t?foo=bar",
            "abfss://c@realacct.dfs.core.windows.net/t#frag"
          }) {
        assertThatThrownBy(
                () ->
                    noKeyVendor.vendAzureCredential(
                        CredentialContext.create(
                            NormalizedURL.from(invalidUrl),
                            CredentialContext.READ_ONLY,
                            Optional.of(sp))))
            .as("URL: %s", invalidUrl)
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
      }

      // 3. Unreadable secret fails with sanitized message (no credential name or secret).
      assertThatThrownBy(
              () ->
                  noKeyVendor.vendAzureCredential(
                      CredentialContext.create(
                          NormalizedURL.from("abfss://c@realacct.dfs.core.windows.net/t"),
                          CredentialContext.READ_ONLY,
                          Optional.of(sp))))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> {
                assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INTERNAL);
                assertThat(e.getErrorMessage())
                    .contains("Contact the server administrator")
                    .doesNotContain("secret-sp-name")
                    .doesNotContain("super-secret-value");
              });

      assertThat(httpCreated.get()).isZero();
    }

    // 4. Invalid Entra fields that fail SDK construction return a sanitized message without
    // referencing server config or naming the stored credential.
    CredentialDAO badTenantSp =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("bad-tenant-sp")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("tenant/with/invalid-chars")
                        .applicationId("client-db")
                        .clientSecret("super-secret-value")),
            "caller",
            secretStore);
    try (AzureCredentialVendor vendor =
        new AzureCredentialVendor(
            props,
            secretStore,
            () ->
                new AzureCredentialVendor.SharedHttpClient(
                    new StubAzureHttpClient().httpClient(), null),
            FIXED_CLOCK)) {
      assertThatThrownBy(
              () ->
                  vendor.vendAzureCredential(
                      CredentialContext.create(
                          NormalizedURL.from("abfss://c@realacct.dfs.core.windows.net/t"),
                          CredentialContext.READ_ONLY,
                          Optional.of(badTenantSp))))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> {
                assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
                assertThat(e.getErrorMessage())
                    .contains("Contact the server administrator")
                    .doesNotContain("bad-tenant-sp")
                    .doesNotContain("tenantId");
              });
    }
  }
}
