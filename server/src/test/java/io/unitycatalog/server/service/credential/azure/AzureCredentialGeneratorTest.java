package io.unitycatalog.server.service.credential.azure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.azure.core.credential.TokenCredential;
import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.FixedDelayOptions;
import com.azure.core.http.policy.RetryOptions;
import com.azure.core.util.Context;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.CredentialUnavailableException;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;
import com.azure.storage.common.sas.SasProtocol;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import com.azure.storage.file.datalake.models.UserDelegationKey;
import com.azure.storage.file.datalake.sas.DataLakeServiceSasSignatureValues;
import com.azure.storage.file.datalake.sas.PathSasPermission;
import com.microsoft.aad.msal4j.MsalClientException;
import io.netty.handler.codec.dns.DefaultDnsQuestion;
import io.netty.handler.codec.dns.DnsRecordType;
import io.netty.handler.ssl.SslHandshakeTimeoutException;
import io.netty.handler.timeout.ReadTimeoutException;
import io.netty.resolver.dns.DnsNameResolverTimeoutException;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertificateException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class AzureCredentialGeneratorTest {

  private static final Instant T0 = Instant.parse("2026-06-01T12:00:00Z");
  private static final String TEST_SECRET = "super-secret-client-secret-value";
  private static final String TEST_UDK_VALUE =
      Base64.getEncoder()
          .encodeToString("unit-test-user-delegation-key-32".getBytes(StandardCharsets.UTF_8));

  private static final String ENTRA_DISCOVERY_JSON =
      "{\"tenant_discovery_endpoint\":"
          + "\"https://login.microsoftonline.com/tenant-1/v2.0/.well-known/openid-configuration\","
          + "\"api-version\":\"1.1\","
          + "\"metadata\":[{\"preferred_network\":\"login.microsoftonline.com\","
          + "\"preferred_cache\":\"login.windows.net\","
          + "\"aliases\":[\"login.microsoftonline.com\",\"login.windows.net\"]}]}";

  private AtomicReference<Instant> currentInstant;
  private Clock clock;
  private HttpClient httpClient;
  private TokenCredential tokenCredential;

  @BeforeEach
  void setUp() {
    currentInstant = new AtomicReference<>(T0);
    clock =
        new Clock() {
          @Override
          public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(java.time.ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return currentInstant.get();
          }
        };
    httpClient = mock(HttpClient.class);
    tokenCredential = mock(TokenCredential.class);
  }

  private DataLakeServiceClient spyRealServiceClient(String account) {
    DataLakeServiceClient realClient =
        new DataLakeServiceClientBuilder()
            .endpoint("https://" + account)
            .httpClient(httpClient)
            .credential(tokenCredential)
            .buildClient();
    return spy(realClient);
  }

  private UserDelegationKey fakeUdk(String objectId, OffsetDateTime start, OffsetDateTime expiry) {
    return new UserDelegationKey()
        .setSignedObjectId(objectId)
        .setSignedTenantId("tenant-1")
        .setSignedStart(start)
        .setSignedExpiry(expiry)
        .setSignedService("b")
        .setSignedVersion("2020-02-10")
        .setValue(TEST_UDK_VALUE);
  }

  private String computeReferenceSignature(
      String account,
      String container,
      String decodedDirectory,
      OffsetDateTime start,
      OffsetDateTime expiry,
      PathSasPermission perms,
      SasProtocol protocol,
      UserDelegationKey udk) {
    DataLakeServiceSasSignatureValues values =
        new DataLakeServiceSasSignatureValues(expiry, perms).setStartTime(start);
    if (protocol != null) {
      values.setProtocol(protocol);
    }
    String accountName = account.substring(0, account.indexOf('.')).toLowerCase(Locale.ROOT);
    String sas =
        new DataLakeServiceClientBuilder()
            .endpoint("https://" + account.toLowerCase(Locale.ROOT))
            .httpClient(httpClient)
            .credential(tokenCredential)
            .buildClient()
            .getFileSystemClient(container)
            .getDirectoryClient(decodedDirectory)
            .generateUserDelegationSas(values, udk, accountName, Context.NONE);
    return parseSasParams(sas).get("sig");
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

  private static CredentialContext context(
      String url, Set<CredentialContext.Privilege> privileges) {
    return CredentialContext.create(NormalizedURL.from(url), privileges, Optional.empty());
  }

  private AzureCredentialGenerator.DatalakeCredentialGenerator generatorForClient(
      String accountHost, DataLakeServiceClient client) {
    return new AzureCredentialGenerator.DatalakeCredentialGenerator(
        accountHost, clock, () -> tokenCredential, (account, cred) -> client);
  }

  @Test
  void testReadOnlyAndReadWriteSasPermissionsProtocolTimestampsAndSignedTarget() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    DataLakeFileSystemClient spiedFs = spy(client.getFileSystemClient("container"));
    clearInvocations(client);
    doReturn(spiedFs).when(client).getFileSystemClient("container");

    OffsetDateTime udkStart = T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC);
    OffsetDateTime udkExpiry = T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC);
    UserDelegationKey udk = fakeUdk("oid-1", udkStart, udkExpiry);
    doReturn(udk).when(client).getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    // SELECT on abfss:// with nested path and trailing slash
    AzureCredential readCred =
        generator.generate(
            context(
                "abfss://container@myaccount.dfs.core.windows.net/warehouse/db/table/",
                CredentialContext.READ_ONLY));
    Map<String, String> readParams = parseSasParams(readCred.getSasToken());

    OffsetDateTime expectedStart = T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC);
    OffsetDateTime expectedExpiry = T0.plus(Duration.ofMinutes(50)).atOffset(ZoneOffset.UTC);
    assertThat(readParams)
        .containsEntry("sp", "rl")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "3")
        .containsEntry("spr", "https")
        .containsEntry("skoid", "oid-1")
        .containsKey("sig");
    assertThat(OffsetDateTime.parse(readParams.get("st")).toInstant())
        .isEqualTo(expectedStart.toInstant());
    assertThat(OffsetDateTime.parse(readParams.get("se")).toInstant())
        .isEqualTo(expectedExpiry.toInstant());
    // Signed interval se - st must stay within 60 minutes (satisfies 1h SAS policy in block mode).
    assertThat(
            Duration.between(
                OffsetDateTime.parse(readParams.get("st")),
                OffsetDateTime.parse(readParams.get("se"))))
        .isEqualTo(Duration.ofHours(1));
    assertThat(readCred.getExpirationTimeInEpochMillis())
        .isEqualTo(expectedExpiry.toInstant().toEpochMilli());

    // Verify exact container, decoded directory, and HMAC signature binding.
    verify(client).getFileSystemClient("container");
    verify(spiedFs).getDirectoryClient("warehouse/db/table");
    PathSasPermission readPerms =
        new PathSasPermission().setReadPermission(true).setListPermission(true);
    String expectedReadSig =
        computeReferenceSignature(
            account,
            "container",
            "warehouse/db/table",
            expectedStart,
            expectedExpiry,
            readPerms,
            SasProtocol.HTTPS_ONLY,
            udk);
    assertThat(readParams.get("sig")).isEqualTo(expectedReadSig);
    // Signing a different container or a different directory at the same depth yields another sig.
    assertThat(readParams.get("sig"))
        .isNotEqualTo(
            computeReferenceSignature(
                account,
                "othercontainer",
                "warehouse/db/table",
                expectedStart,
                expectedExpiry,
                readPerms,
                SasProtocol.HTTPS_ONLY,
                udk));
    assertThat(readParams.get("sig"))
        .isNotEqualTo(
            computeReferenceSignature(
                account,
                "container",
                "warehouse/db/other",
                expectedStart,
                expectedExpiry,
                readPerms,
                SasProtocol.HTTPS_ONLY,
                udk));

    // Escaped space path: the stored text is the literal path, so the SAS signs "warehouse/a%20b"
    // and is never decoded to "warehouse/a b".
    AzureCredential encodedSpaceCred =
        generator.generate(
            context(
                "abfss://container@myaccount.dfs.core.windows.net/warehouse/a%20b",
                CredentialContext.READ_ONLY));
    Map<String, String> spaceParams = parseSasParams(encodedSpaceCred.getSasToken());
    assertThat(spaceParams)
        .containsEntry("sp", "rl")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "2")
        .containsEntry("spr", "https");
    verify(spiedFs).getDirectoryClient("warehouse/a%20b");
    assertThat(spaceParams.get("sig"))
        .isEqualTo(
            computeReferenceSignature(
                account,
                "container",
                "warehouse/a%20b",
                expectedStart,
                expectedExpiry,
                readPerms,
                SasProtocol.HTTPS_ONLY,
                udk));
    assertThat(spaceParams.get("sig"))
        .isNotEqualTo(
            computeReferenceSignature(
                account,
                "container",
                "warehouse/a b",
                expectedStart,
                expectedExpiry,
                readPerms,
                SasProtocol.HTTPS_ONLY,
                udk));

    // READ_WRITE (SELECT + UPDATE) on abfss:// with single-segment path
    AzureCredential rwCred =
        generator.generate(
            context(
                "abfss://container@myaccount.dfs.core.windows.net/table",
                CredentialContext.READ_WRITE));
    Map<String, String> rwParams = parseSasParams(rwCred.getSasToken());

    assertThat(rwParams)
        .containsEntry("sp", "rcwdlm")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "1")
        .containsEntry("spr", "https");
    verify(spiedFs).getDirectoryClient("table");

    // UPDATE alone also yields least-privilege read-write permissions (rcwdlm), without Execute
    // (e) or Add (a)
    AzureCredential updateOnlyCred =
        generator.generate(
            context(
                "abfs://container@myaccount.dfs.core.windows.net/a/b",
                Set.of(CredentialContext.Privilege.UPDATE)));
    Map<String, String> abfsParams = parseSasParams(updateOnlyCred.getSasToken());

    assertThat(abfsParams)
        .containsEntry("sp", "rcwdlm")
        .containsEntry("sr", "d")
        .containsEntry("sdd", "2")
        // abfs:// remains compatible without spr=https
        .doesNotContainKey("spr");
    verify(spiedFs).getDirectoryClient("a/b");

    // Account name containing "blob" and Azure DNS zone endpoints must both sign with the
    // canonical account name.
    for (String specialHost :
        new String[] {"myblobstore.dfs.core.windows.net", "myaccount.z13.dfs.storage.azure.net"}) {
      DataLakeServiceClient specialClient = spyRealServiceClient(specialHost);
      doReturn(udk).when(specialClient).getUserDelegationKey(any(), any());
      AzureCredentialGenerator.DatalakeCredentialGenerator specialGenerator =
          generatorForClient(specialHost, specialClient);
      AzureCredential specialCred =
          specialGenerator.generate(
              context("abfss://container@" + specialHost + "/dir", CredentialContext.READ_ONLY));
      Map<String, String> specialParams = parseSasParams(specialCred.getSasToken());
      String expectedAccountName = specialHost.substring(0, specialHost.indexOf('.'));
      assertThat(specialParams)
          .containsEntry("sp", "rl")
          .containsEntry("sr", "d")
          .containsEntry("sdd", "1")
          .containsEntry("spr", "https");
      assertThat(specialParams.get("sig"))
          .isEqualTo(
              computeReferenceSignature(
                  expectedAccountName + ".dfs.core.windows.net",
                  "container",
                  "dir",
                  expectedStart,
                  expectedExpiry,
                  readPerms,
                  SasProtocol.HTTPS_ONLY,
                  udk));
    }
  }

  @Test
  void testReusesSingleServiceClientAndRejectsMismatchedHost() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    doReturn(
            fakeUdk(
                "oid-reuse",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)))
        .when(client)
        .getUserDelegationKey(any(), any());

    AtomicInteger credCalls = new AtomicInteger();
    AtomicInteger serviceClientCalls = new AtomicInteger();
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        new AzureCredentialGenerator.DatalakeCredentialGenerator(
            account,
            clock,
            () -> {
              credCalls.incrementAndGet();
              return tokenCredential;
            },
            (acct, cred) -> {
              assertThat(acct).isEqualTo(account);
              assertThat(cred).isSameAs(tokenCredential);
              serviceClientCalls.incrementAndGet();
              return client;
            });

    generator.generate(context("abfss://c1@" + account + "/t1", CredentialContext.READ_ONLY));
    generator.generate(context("abfss://c2@" + account + "/t2", CredentialContext.READ_WRITE));
    assertThat(credCalls.get()).isEqualTo(1);
    assertThat(serviceClientCalls.get()).isEqualTo(1);

    assertThatThrownBy(
            () ->
                generator.generate(
                    context(
                        "abfss://c1@otheraccount.dfs.core.windows.net/t1",
                        CredentialContext.READ_ONLY)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
  }

  @Test
  void testResolvePrivilegesLeastPrivilegePermissions() {
    PathSasPermission selectPerms =
        AzureCredentialGenerator.DatalakeCredentialGenerator.resolvePrivileges(
            CredentialContext.READ_ONLY);
    assertThat(selectPerms.hasReadPermission()).isTrue();
    assertThat(selectPerms.hasListPermission()).isTrue();
    assertThat(selectPerms.hasCreatePermission()).isFalse();
    assertThat(selectPerms.hasWritePermission()).isFalse();
    assertThat(selectPerms.hasDeletePermission()).isFalse();
    assertThat(selectPerms.hasMovePermission()).isFalse();
    assertThat(selectPerms.hasAddPermission()).isFalse();
    assertThat(selectPerms.hasExecutePermission()).isFalse();
    assertThat(selectPerms.hasManageOwnershipPermission()).isFalse();
    assertThat(selectPerms.hasManageAccessControlPermission()).isFalse();
    assertThat(selectPerms.toString()).isEqualTo("rl");

    PathSasPermission updatePerms =
        AzureCredentialGenerator.DatalakeCredentialGenerator.resolvePrivileges(
            Set.of(CredentialContext.Privilege.UPDATE));
    assertThat(updatePerms.hasReadPermission()).isTrue();
    assertThat(updatePerms.hasCreatePermission()).isTrue();
    assertThat(updatePerms.hasWritePermission()).isTrue();
    assertThat(updatePerms.hasDeletePermission()).isTrue();
    assertThat(updatePerms.hasListPermission()).isTrue();
    assertThat(updatePerms.hasMovePermission()).isTrue();
    assertThat(updatePerms.hasAddPermission()).isFalse();
    assertThat(updatePerms.hasExecutePermission()).isFalse();
    assertThat(updatePerms.hasManageOwnershipPermission()).isFalse();
    assertThat(updatePerms.hasManageAccessControlPermission()).isFalse();
    assertThat(updatePerms.toString()).isEqualTo("rcwdlm");
  }

  @Test
  void testUdkCachingReusesKeyUntilRefreshMarginAndIsolatesAccounts() {
    String accountA = "accounta.dfs.core.windows.net";
    String accountB = "accountb.dfs.core.windows.net";
    DataLakeServiceClient clientA = spyRealServiceClient(accountA);
    DataLakeServiceClient clientB = spyRealServiceClient(accountB);

    doReturn(
            fakeUdk(
                "oid-a-1",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)),
            fakeUdk(
                "oid-a-2",
                T0.plus(Duration.ofMinutes(40)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(160)).atOffset(ZoneOffset.UTC)))
        .when(clientA)
        .getUserDelegationKey(any(), any());
    doReturn(
            fakeUdk(
                "oid-b-1",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)))
        .when(clientB)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generatorA =
        generatorForClient(accountA, clientA);
    AzureCredentialGenerator.DatalakeCredentialGenerator generatorB =
        generatorForClient(accountB, clientB);

    // Initial request fetches UDK for [T0 - 10m, T0 + 110m]
    AzureCredential firstA =
        generatorA.generate(
            context("abfss://c1@" + accountA + "/tbl1", CredentialContext.READ_ONLY));
    assertThat(parseSasParams(firstA.getSasToken())).containsEntry("skoid", "oid-a-1");

    ArgumentCaptor<OffsetDateTime> startCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
    ArgumentCaptor<OffsetDateTime> expiryCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
    verify(clientA, times(1)).getUserDelegationKey(startCaptor.capture(), expiryCaptor.capture());
    assertThat(startCaptor.getValue().toInstant()).isEqualTo(T0.minus(Duration.ofMinutes(10)));
    assertThat(expiryCaptor.getValue().toInstant()).isEqualTo(T0.plus(Duration.ofMinutes(110)));

    // Different container on the same account at T0 + 49m59s (1s before refresh margin) hits cache
    currentInstant.set(T0.plus(Duration.ofMinutes(50)).minusSeconds(1));
    AzureCredential hitA =
        generatorA.generate(
            context("abfss://c2@" + accountA + "/tbl2", CredentialContext.READ_WRITE));
    assertThat(parseSasParams(hitA.getSasToken())).containsEntry("skoid", "oid-a-1");
    verify(clientA, times(1)).getUserDelegationKey(any(), any());

    // Generator rejects locations targeting a different storage account host.
    assertThatThrownBy(
            () ->
                generatorA.generate(
                    context("abfss://c1@" + accountB + "/tbl1", CredentialContext.READ_ONLY)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));

    // Different storage account has its own generator and UDK cache
    AzureCredential firstB =
        generatorB.generate(
            context("abfss://c1@" + accountB + "/tbl1", CredentialContext.READ_ONLY));
    assertThat(parseSasParams(firstB.getSasToken())).containsEntry("skoid", "oid-b-1");
    verify(clientB, times(1)).getUserDelegationKey(any(), any());

    // At T0 + 50m (exactly udkExpiry - 60m), cached UDK is refreshed
    currentInstant.set(T0.plus(Duration.ofMinutes(50)));
    AzureCredential refreshedA =
        generatorA.generate(
            context("abfss://c1@" + accountA + "/tbl1", CredentialContext.READ_ONLY));
    assertThat(parseSasParams(refreshedA.getSasToken())).containsEntry("skoid", "oid-a-2");
    verify(clientA, times(2)).getUserDelegationKey(any(), any());

    // Immediately after refresh, the new UDK is served from cache
    currentInstant.set(T0.plus(Duration.ofMinutes(60)));
    AzureCredential hitAfterRefreshA =
        generatorA.generate(
            context("abfss://c1@" + accountA + "/tbl1", CredentialContext.READ_ONLY));
    assertThat(parseSasParams(hitAfterRefreshA.getSasToken())).containsEntry("skoid", "oid-a-2");
    verify(clientA, times(2)).getUserDelegationKey(any(), any());
  }

  @Test
  void testConcurrentCacheMissesShareSingleUdkFetch() throws Exception {
    int numWaiters = 15;
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);

    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch allowFetchToFinish = new CountDownLatch(1);
    AtomicInteger fetchCount = new AtomicInteger();
    UserDelegationKey udk =
        fakeUdk(
            "oid-single-flight",
            T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
            T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC));

    doAnswer(
            inv -> {
              fetchCount.incrementAndGet();
              fetchStarted.countDown();
              assertThat(allowFetchToFinish.await(5, TimeUnit.SECONDS)).isTrue();
              return udk;
            })
        .when(client)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    ExecutorService pool = Executors.newFixedThreadPool(1 + numWaiters);
    List<Future<AzureCredential>> futures = new ArrayList<>();
    try {
      futures.add(
          pool.submit(
              () ->
                  generator.generate(
                      context(
                          "abfss://container@" + account + "/leader",
                          CredentialContext.READ_ONLY))));
      assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<?> inFlight = generator.cachedOrInFlightUdkFuture();
      assertThat(inFlight).isNotNull();
      int baselineDependents = inFlight.getNumberOfDependents();

      for (int i = 0; i < numWaiters; i++) {
        String path = "abfss://container@" + account + "/table-" + i;
        futures.add(
            pool.submit(() -> generator.generate(context(path, CredentialContext.READ_ONLY))));
      }

      awaitInFlightWaiters(inFlight, baselineDependents + numWaiters);
      allowFetchToFinish.countDown();

      for (Future<AzureCredential> future : futures) {
        AzureCredential cred = future.get(10, TimeUnit.SECONDS);
        assertThat(parseSasParams(cred.getSasToken()))
            .containsEntry("skoid", "oid-single-flight")
            .containsKey("sig");
      }
      assertThat(fetchCount.get()).isEqualTo(1);
      verify(client, times(1)).getUserDelegationKey(any(), any());
    } finally {
      allowFetchToFinish.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void testConcurrentCacheMissesShareFailureAndAllowSubsequentRetry() throws Exception {
    int numWaiters = 15;
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);

    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch allowFetchToFinish = new CountDownLatch(1);
    AtomicInteger fetchCount = new AtomicInteger();
    UserDelegationKey recoveredUdk =
        fakeUdk(
            "oid-recovered",
            T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
            T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC));

    doAnswer(
            inv -> {
              int attempt = fetchCount.incrementAndGet();
              if (attempt == 1) {
                fetchStarted.countDown();
                assertThat(allowFetchToFinish.await(5, TimeUnit.SECONDS)).isTrue();
                throw dataLakeStorageException(503, "ServerBusy");
              }
              return recoveredUdk;
            })
        .when(client)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    ExecutorService pool = Executors.newFixedThreadPool(1 + numWaiters);
    List<Future<AzureCredential>> futures = new ArrayList<>();
    try {
      futures.add(
          pool.submit(
              () ->
                  generator.generate(
                      context(
                          "abfss://container@" + account + "/leader",
                          CredentialContext.READ_ONLY))));
      assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<?> inFlight = generator.cachedOrInFlightUdkFuture();
      assertThat(inFlight).isNotNull();
      int baselineDependents = inFlight.getNumberOfDependents();

      for (int i = 0; i < numWaiters; i++) {
        String path = "abfss://container@" + account + "/table-" + i;
        futures.add(
            pool.submit(() -> generator.generate(context(path, CredentialContext.READ_ONLY))));
      }

      awaitInFlightWaiters(inFlight, baselineDependents + numWaiters);
      allowFetchToFinish.countDown();

      for (Future<AzureCredential> future : futures) {
        assertThatThrownBy(() -> future.get(10, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .cause()
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      }
      // All 16 callers shared the single failed Azure fetch rather than stacking 16 retries.
      assertThat(fetchCount.get()).isEqualTo(1);
      assertThat(generator.cachedOrInFlightUdkFuture()).isNull();

      // A subsequent caller retries and succeeds once Azure recovers.
      AzureCredential recovered =
          generator.generate(
              context(
                  "abfss://container@" + account + "/table-retry", CredentialContext.READ_ONLY));
      assertThat(parseSasParams(recovered.getSasToken())).containsEntry("skoid", "oid-recovered");
      assertThat(fetchCount.get()).isEqualTo(2);
      verify(client, times(2)).getUserDelegationKey(any(), any());
    } finally {
      allowFetchToFinish.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void testInterruptedUdkFetchRestoresLeaderInterruptFlagAndNotifiesWaitersWithUnavailable()
      throws Exception {
    int numWaiters = 3;
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);

    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch allowFetchToFinish = new CountDownLatch(1);
    AtomicInteger fetchCount = new AtomicInteger();
    UserDelegationKey recoveredUdk =
        fakeUdk(
            "oid-after-interrupt",
            T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
            T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC));

    doAnswer(
            inv -> {
              int attempt = fetchCount.incrementAndGet();
              if (attempt == 1) {
                fetchStarted.countDown();
                assertThat(allowFetchToFinish.await(5, TimeUnit.SECONDS)).isTrue();
                throw Exceptions.propagate(new InterruptedException("retry sleep interrupted"));
              }
              return recoveredUdk;
            })
        .when(client)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);
    ExecutorService pool = Executors.newFixedThreadPool(1 + numWaiters);
    try {
      Future<Boolean> leaderFuture =
          pool.submit(
              () -> {
                try {
                  assertThatThrownBy(
                          () ->
                              generator.generate(
                                  context(
                                      "abfss://container@" + account + "/leader",
                                      CredentialContext.READ_ONLY)))
                      .isInstanceOfSatisfying(
                          BaseException.class,
                          e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
                  return Thread.interrupted();
                } finally {
                  // Ensure pooled thread's interrupt status is cleared even on assertion failure.
                  Thread.interrupted();
                }
              });

      assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();
      CompletableFuture<?> inFlight = generator.cachedOrInFlightUdkFuture();
      assertThat(inFlight).isNotNull();
      int baselineDependents = inFlight.getNumberOfDependents();

      List<Future<Boolean>> waiterFutures = new ArrayList<>();
      for (int i = 0; i < numWaiters; i++) {
        String path = "abfss://container@" + account + "/waiter-" + i;
        waiterFutures.add(
            pool.submit(
                () -> {
                  assertThatThrownBy(
                          () -> generator.generate(context(path, CredentialContext.READ_ONLY)))
                      .isInstanceOfSatisfying(
                          BaseException.class,
                          e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
                  return Thread.currentThread().isInterrupted();
                }));
      }

      awaitInFlightWaiters(inFlight, baselineDependents + numWaiters);
      allowFetchToFinish.countDown();

      assertThat(leaderFuture.get(10, TimeUnit.SECONDS)).isTrue();
      for (Future<Boolean> waiterFuture : waiterFutures) {
        assertThat(waiterFuture.get(10, TimeUnit.SECONDS)).isFalse();
      }
      assertThat(fetchCount.get()).isEqualTo(1);
      assertThat(generator.cachedOrInFlightUdkFuture()).isNull();

      // Subsequent request retries cleanly and succeeds.
      AzureCredential recovered =
          generator.generate(
              context("abfss://container@" + account + "/retry", CredentialContext.READ_ONLY));
      assertThat(parseSasParams(recovered.getSasToken()))
          .containsEntry("skoid", "oid-after-interrupt");
      assertThat(fetchCount.get()).isEqualTo(2);
    } finally {
      allowFetchToFinish.countDown();
      pool.shutdownNow();
    }
  }

  private static void awaitInFlightWaiters(CompletableFuture<?> inFlight, int expectedDependents) {
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (inFlight.getNumberOfDependents() < expectedDependents) {
      assertThat(System.nanoTime())
          .as("Timed out waiting for %d dependents on in-flight UDK fetch", expectedDependents)
          .isLessThan(deadlineNanos);
      Thread.onSpinWait();
    }
  }

  @Test
  void testShortLivedUdkCapsSasExpiryAndIsNotCached() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    Instant shortExpiry = T0.plus(Duration.ofMinutes(20));
    // UDK expires in 20 minutes (< 50m SAS expiry and < 60m refresh margin).
    doReturn(
            fakeUdk(
                "oid-short-1",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                shortExpiry.atOffset(ZoneOffset.UTC)),
            fakeUdk(
                "oid-short-2",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)))
        .when(client)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    AzureCredential first =
        generator.generate(context("abfss://c@" + account + "/t", CredentialContext.READ_ONLY));
    Map<String, String> firstParams = parseSasParams(first.getSasToken());
    assertThat(firstParams).containsEntry("skoid", "oid-short-1");
    assertThat(OffsetDateTime.parse(firstParams.get("se")).toInstant()).isEqualTo(shortExpiry);
    assertThat(first.getExpirationTimeInEpochMillis()).isEqualTo(shortExpiry.toEpochMilli());

    // Next call must not reuse the short-lived entry and must fetch again with full 50m expiry.
    AzureCredential second =
        generator.generate(context("abfss://c@" + account + "/t", CredentialContext.READ_ONLY));
    Map<String, String> secondParams = parseSasParams(second.getSasToken());
    assertThat(secondParams).containsEntry("skoid", "oid-short-2");
    assertThat(OffsetDateTime.parse(secondParams.get("se")).toInstant())
        .isEqualTo(T0.plus(Duration.ofMinutes(50)));
    assertThat(second.getExpirationTimeInEpochMillis())
        .isEqualTo(T0.plus(Duration.ofMinutes(50)).toEpochMilli());
    verify(client, times(2)).getUserDelegationKey(any(), any());
  }

  @Test
  void testExpiredAndNullUdkRejectedAndNotCached() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    doReturn(
            // Null key
            null,
            // Signed expiry == now (already expired)
            fakeUdk(
                "oid-expired-now",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.atOffset(ZoneOffset.UTC)),
            // Signed expiry in the past
            fakeUdk(
                "oid-expired-past",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.minus(Duration.ofMinutes(1)).atOffset(ZoneOffset.UTC)),
            // Signed expiry <= signed start
            fakeUdk(
                "oid-inverted",
                T0.plus(Duration.ofMinutes(30)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(20)).atOffset(ZoneOffset.UTC)),
            // Valid key on subsequent retry
            fakeUdk(
                "oid-valid",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)))
        .when(client)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);
    CredentialContext ctx = context("abfss://c@" + account + "/t", CredentialContext.READ_ONLY);

    for (int i = 0; i < 4; i++) {
      assertThatThrownBy(() -> generator.generate(ctx))
          .isInstanceOfSatisfying(
              BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INTERNAL));
    }

    // Null and expired keys were never cached, so the next call fetches the valid key.
    AzureCredential recovered = generator.generate(ctx);
    assertThat(parseSasParams(recovered.getSasToken())).containsEntry("skoid", "oid-valid");
    verify(client, times(5)).getUserDelegationKey(any(), any());
  }

  @Test
  void testNonPublicMixedCaseAndNonAsciiHostsRejectedBeforeRequestingUdk() {
    DataLakeServiceClient client = mock(DataLakeServiceClient.class);
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient("myaccount.dfs.core.windows.net", client);

    char kelvinSign = 0x212A;
    for (String unsupportedUrl :
        new String[] {
          "abfss://c@myaccount.dfs.core.usgovcloudapi.net/dir",
          "abfss://c@myaccount.dfs.core.chinacloudapi.cn/dir",
          "abfss://c@myaccount.blob.core.windows.net/dir",
          "abfss://c@myaccount.attacker.com/dir",
          "abfss://c@MyAccount.dfs.core.windows.net/dir",
          "abfss://c@myaccount.DFS.CORE.WINDOWS.NET/dir",
          "abfss://c@my" + kelvinSign + "acct.dfs.core.windows.net/dir"
        }) {
      assertThatThrownBy(
              () -> generator.generate(context(unsupportedUrl, CredentialContext.READ_ONLY)))
          .as("URL: %s", unsupportedUrl)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }
    verify(client, never()).getUserDelegationKey(any(), any());
  }

  @Test
  void testMultiLocationAndEmptyLocationRejectedLoudly() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    NormalizedURL loc1 = NormalizedURL.from("abfss://c@myaccount.dfs.core.windows.net/table1");
    NormalizedURL loc2 = NormalizedURL.from("abfss://c@myaccount.dfs.core.windows.net/table2");

    CredentialContext multiLocCtx =
        CredentialContext.builder()
            .storageScheme(UriScheme.ABFSS)
            .storageBase(loc1.getStorageBase())
            .privileges(CredentialContext.READ_ONLY)
            .locations(List.of(loc1, loc2))
            .credentialDAO(Optional.empty())
            .build();

    assertThatThrownBy(() -> generator.generate(multiLocCtx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(e.getErrorMessage()).contains("exactly one location");
            });

    CredentialContext emptyLocCtx =
        CredentialContext.builder()
            .storageScheme(UriScheme.ABFSS)
            .storageBase(loc1.getStorageBase())
            .privileges(CredentialContext.READ_ONLY)
            .locations(List.of())
            .credentialDAO(Optional.empty())
            .build();

    assertThatThrownBy(() -> generator.generate(emptyLocCtx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));

    verify(client, never()).getUserDelegationKey(any(), any());
  }

  @Test
  void testEmptyPrivilegesRejectedLoudly() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    assertThatThrownBy(
            () ->
                generator.generate(
                    context("abfss://c@myaccount.dfs.core.windows.net/table", Set.of())))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    verify(client, never()).getUserDelegationKey(any(), any());
  }

  @ParameterizedTest
  @CsvSource({
    "400, InvalidQueryParameterValue, INTERNAL",
    "400, HierarchicalNamespaceNotEnabled, FAILED_PRECONDITION",
    "400, FeatureNotSupportedForAccount, FAILED_PRECONDITION",
    "400, AccountIsDisabled, FAILED_PRECONDITION",
    "400, AccountRequiresHttps, FAILED_PRECONDITION",
    "401, AuthenticationFailed, FAILED_PRECONDITION",
    "403, AuthorizationPermissionMismatch, FAILED_PRECONDITION",
    "403, AccountIsDisabled, FAILED_PRECONDITION",
    "403, AccountRequiresHttps, FAILED_PRECONDITION",
    "403, HierarchicalNamespaceNotEnabled, FAILED_PRECONDITION",
    "404, AccountNotFound, FAILED_PRECONDITION",
    "408, OperationTimedOut, UNAVAILABLE",
    "409, AccountBeingCreated, INTERNAL",
    "429, ServerBusy, UNAVAILABLE",
    "500, InternalError, UNAVAILABLE",
    "503, ServerBusy, UNAVAILABLE"
  })
  void testDataLakeStorageHttpStatusMapping(
      int statusCode, String azureErrorCode, ErrorCode expectedErrorCode) {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);
    CredentialContext ctx = context("abfss://c@" + account + "/table", CredentialContext.READ_ONLY);

    doThrow(dataLakeStorageException(statusCode, azureErrorCode))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, expectedErrorCode);
  }

  @Test
  void testRecognizedStorageErrorCodesTakePrecedenceOverStatusCodeFallbacks() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);
    CredentialContext ctx = context("abfss://c@" + account + "/table", CredentialContext.READ_ONLY);

    // HTTP 403 AccountIsDisabled must report disabled account, not Storage Blob Delegator role.
    doThrow(dataLakeStorageException(403, "AccountIsDisabled"))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertThatThrownBy(() -> generator.generate(ctx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
              assertThat(e.getErrorMessage()).contains("disabled");
              assertThat(e.getErrorMessage()).doesNotContain("Storage Blob Delegator");
            });

    doThrow(dataLakeStorageException(403, "AccountRequiresHttps"))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertThatThrownBy(() -> generator.generate(ctx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
              assertThat(e.getErrorMessage()).contains("HTTPS");
              assertThat(e.getErrorMessage()).doesNotContain("Storage Blob Delegator");
            });

    doThrow(dataLakeStorageException(400, "HierarchicalNamespaceNotEnabled"))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertThatThrownBy(() -> generator.generate(ctx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
              assertThat(e.getErrorMessage()).contains("hierarchical namespace");
            });

    doThrow(dataLakeStorageException(403, "AuthorizationPermissionMismatch"))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertThatThrownBy(() -> generator.generate(ctx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
              assertThat(e.getErrorMessage()).contains("Storage Blob Delegator");
            });
  }

  @Test
  void testErrorMappingForAuthStorageAndNetworkFailures() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);
    CredentialContext ctx = context("abfss://c@" + account + "/table", CredentialContext.READ_ONLY);

    // 1. ClientAuthenticationException (including wrapped in CompletionException)
    ClientAuthenticationException authErr =
        new ClientAuthenticationException("Invalid client secret " + TEST_SECRET, null);
    doThrow(new CompletionException(authErr)).when(client).getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.FAILED_PRECONDITION);

    // 2. CredentialUnavailableException (wrapped via Reactor Exceptions.propagate)
    CredentialUnavailableException credUnavailable =
        new CredentialUnavailableException("Credential unavailable: " + TEST_SECRET);
    doThrow(Exceptions.propagate(credUnavailable)).when(client).getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.FAILED_PRECONDITION);

    // 3. MSAL client errors without an IOException cause: permanent -> FAILED_PRECONDITION,
    // transient error codes -> UNAVAILABLE
    for (Object[] row :
        new Object[][] {
          {"invalid_instance_discovery_metadata", ErrorCode.FAILED_PRECONDITION},
          {"http_timeout", ErrorCode.UNAVAILABLE},
          {"throttled_request", ErrorCode.UNAVAILABLE},
          {"invalid_json", ErrorCode.UNAVAILABLE},
        }) {
      ClientAuthenticationException msalErr =
          new ClientAuthenticationException(
              "msal client error",
              null,
              new MsalClientException("msal " + TEST_SECRET, (String) row[0]));
      doThrow(msalErr).when(client).getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, (ErrorCode) row[1]);
    }

    // 4. Generic HttpResponseException (with and without an HttpResponse)
    HttpRequest dummyRequest =
        new HttpRequest(HttpMethod.POST, "https://" + account + "/?comp=userdelegationkey");
    doThrow(
            new HttpResponseException(
                "Unauthorized " + TEST_SECRET,
                mockHttpResponse(dummyRequest, 401, new HttpHeaders(), "")))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.FAILED_PRECONDITION);

    doThrow(
            new HttpResponseException(
                "Service unavailable " + TEST_SECRET,
                mockHttpResponse(dummyRequest, 503, new HttpHeaders(), "")))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.UNAVAILABLE);

    doThrow(
            new HttpResponseException(
                "Conflict " + TEST_SECRET,
                mockHttpResponse(dummyRequest, 409, new HttpHeaders(), "")))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.INTERNAL);

    doThrow(new HttpResponseException("No response " + TEST_SECRET, null))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.INTERNAL);

    // 5a. Unresolvable storage account host -> FAILED_PRECONDITION (non-retryable);
    // temporary DNS failures (EAI_AGAIN / resolver timeout) -> UNAVAILABLE (retryable)
    doThrow(new UncheckedIOException(new UnknownHostException(account)))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.FAILED_PRECONDITION);

    UnknownHostException nettyDnsTimeout = new UnknownHostException("Failed to resolve " + account);
    nettyDnsTimeout.initCause(
        new DnsNameResolverTimeoutException(
            InetSocketAddress.createUnresolved("127.0.0.1", 53),
            new DefaultDnsQuestion(account, DnsRecordType.A),
            "query timed out"));
    UnknownHostException jdkDnsTimeout = new UnknownHostException("Failed to resolve " + account);
    jdkDnsTimeout.initCause(new TimeoutException("query timed out"));
    for (UnknownHostException tempDnsErr :
        List.of(
            new UnknownHostException(account + ": Temporary failure in name resolution"),
            nettyDnsTimeout,
            jdkDnsTimeout)) {
      doThrow(new UncheckedIOException(tempDnsErr)).when(client).getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.UNAVAILABLE);
    }

    // Generic ClientAuthenticationException wrapping a direct IOException (no MSAL wrapper) ->
    // UNAVAILABLE
    doThrow(
            new ClientAuthenticationException(
                "entra io error " + TEST_SECRET,
                null,
                new IOException("Connection reset " + TEST_SECRET)))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.UNAVAILABLE);

    // 5b. Permanent TLS trust / peer verification failures on Storage and Entra paths ->
    // FAILED_PRECONDITION (non-retryable)
    SSLHandshakeException certFailure =
        new SSLHandshakeException("PKIX path building failed " + TEST_SECRET);
    certFailure.initCause(new CertificateException("untrusted root " + TEST_SECRET));
    SSLHandshakeException certPathFailure =
        new SSLHandshakeException("PKIX path building failed " + TEST_SECRET);
    certPathFailure.initCause(new CertPathBuilderException("unable to find path " + TEST_SECRET));
    for (IOException tlsErr :
        List.<IOException>of(
            certFailure,
            certPathFailure,
            new SSLPeerUnverifiedException("Host verification failed " + TEST_SECRET))) {
      doThrow(new UncheckedIOException(tlsErr)).when(client).getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.FAILED_PRECONDITION);

      doThrow(
              new ClientAuthenticationException(
                  "msal tls error", null, new MsalClientException(tlsErr)))
          .when(client)
          .getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.FAILED_PRECONDITION);
    }

    // 5c. Transient TLS handshake timeouts and mid-handshake EOF resets on Storage and Entra
    // paths -> UNAVAILABLE (retryable)
    SSLHandshakeException eofHandshake =
        new SSLHandshakeException("Remote host terminated the handshake " + TEST_SECRET);
    eofHandshake.initCause(new EOFException("SSL peer shut down incorrectly"));
    for (IOException transientTlsErr :
        List.<IOException>of(
            new SslHandshakeTimeoutException("handshake timed out " + TEST_SECRET), eofHandshake)) {
      doThrow(new UncheckedIOException(transientTlsErr))
          .when(client)
          .getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.UNAVAILABLE);

      doThrow(
              new ClientAuthenticationException(
                  "msal transient tls error", null, new MsalClientException(transientTlsErr)))
          .when(client)
          .getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.UNAVAILABLE);
    }

    // 5d. Transient network and timeout failures -> UNAVAILABLE
    for (RuntimeException networkErr :
        List.<RuntimeException>of(
            new UncheckedIOException(new IOException("Connection reset by peer")),
            Exceptions.propagate(new TimeoutException("Timed out")),
            ReadTimeoutException.INSTANCE)) {
      doAnswer(
              inv -> {
                throw networkErr;
              })
          .when(client)
          .getUserDelegationKey(any(), any());
      assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.UNAVAILABLE);
    }

    // 6. Unexpected non-HTTP runtime exception -> INTERNAL (without leaking secrets)
    doThrow(new IllegalStateException("Unexpected SDK bug " + TEST_SECRET))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.INTERNAL);

    // 7. Null UDK returned by Azure Storage -> INTERNAL and not cached
    doReturn(
            null,
            fakeUdk(
                "oid-after-null",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(generator, ctx, ErrorCode.INTERNAL);
    AzureCredential recovered = generator.generate(ctx);
    assertThat(parseSasParams(recovered.getSasToken())).containsEntry("skoid", "oid-after-null");

    // 8. Unexpected runtime exception during post-fetch key processing -> leader gets sanitized
    // INTERNAL BaseException and slot is cleared
    UserDelegationKey brokenKey = mock(UserDelegationKey.class);
    when(brokenKey.getSignedExpiry())
        .thenThrow(new NullPointerException("malformed key " + TEST_SECRET));
    AzureCredentialGenerator.DatalakeCredentialGenerator freshGenerator =
        generatorForClient(account, client);
    doReturn(
            brokenKey,
            fakeUdk(
                "oid-after-npe",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                T0.plus(Duration.ofMinutes(110)).atOffset(ZoneOffset.UTC)))
        .when(client)
        .getUserDelegationKey(any(), any());
    assertErrorCodeAndNoSecretLeak(freshGenerator, ctx, ErrorCode.INTERNAL);
    AzureCredential recoveredAfterNpe = freshGenerator.generate(ctx);
    assertThat(parseSasParams(recoveredAfterNpe.getSasToken()))
        .containsEntry("skoid", "oid-after-npe");
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "bad tenant/id, client-1, " + TEST_SECRET,
        "tenant?invalid=1, client-1, " + TEST_SECRET,
        "NULL, client-1, " + TEST_SECRET,
        "'', client-1, " + TEST_SECRET,
        "tenant-1, NULL, " + TEST_SECRET,
        "tenant-1, '', " + TEST_SECRET,
        "tenant-1, client-1, NULL",
        "tenant-1, client-1, ''"
      },
      nullValues = "NULL")
  void testMalformedOrMissingEntraConfigMappedToFailedPrecondition(
      String tenantId, String clientId, String clientSecret) {
    String account = "myaccount.dfs.core.windows.net";
    ADLSStorageConfig badConfig =
        ADLSStorageConfig.builder()
            .storageAccountName("myaccount")
            .tenantId(tenantId)
            .clientId(clientId)
            .clientSecret(clientSecret)
            .build();
    // Exercise the real ClientSecretCredentialBuilder (not a mock) to verify invalid server
    // configuration fails with sanitized FAILED_PRECONDITION before contacting Azure Storage.
    assertThatThrownBy(
            () ->
                new AzureCredentialGenerator.DatalakeCredentialGenerator(
                    badConfig, account, httpClient, clock))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
              assertThat(e.getErrorMessage()).doesNotContain(TEST_SECRET);
            });
  }

  @Test
  void testRealPinnedSdkMsalExceptionChains() {
    String account = "myaccount.dfs.core.windows.net";
    CredentialContext ctx = context("abfss://c@" + account + "/table", CredentialContext.READ_ONLY);

    // 1. Invalid client secret -> real azure-identity + msal4j MsalServiceException (HTTP 401)
    assertRealSdkEntraResponseMapped(
        "client-bad-secret",
        ctx,
        401,
        new HttpHeaders(),
        "{\"error\":\"invalid_client\",\"error_description\":\"AADSTS7000215: Invalid client secret"
            + " provided: "
            + TEST_SECRET
            + "\"}",
        ErrorCode.FAILED_PRECONDITION);

    // 2. Entra throttling -> real MsalServiceException (HTTP 429) -> UNAVAILABLE
    assertRealSdkEntraResponseMapped(
        "client-throttled",
        ctx,
        429,
        new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "1"),
        "{\"error\":\"temporarily_unavailable\",\"error_description\":\"Too many requests\"}",
        ErrorCode.UNAVAILABLE);

    // 3. Entra service outage with JSON body -> real MsalServiceException (HTTP 503) -> UNAVAILABLE
    assertRealSdkEntraResponseMapped(
        "client-503-json",
        ctx,
        503,
        new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "1"),
        "{\"error\":\"server_error\",\"error_description\":\"Service unavailable\"}",
        ErrorCode.UNAVAILABLE);

    // 4. Entra service outage with empty body (MSAL leaves statusCode() null and embeds status in
    // message) -> UNAVAILABLE
    assertRealSdkEntraResponseMapped(
        "client-503-empty",
        ctx,
        503,
        new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "1"),
        "",
        ErrorCode.UNAVAILABLE);

    // 5. Entra token endpoint HTML 503 -> MSAL INVALID_JSON without statusCode -> UNAVAILABLE
    String html503 = "<html><body><h1>503 Service Unavailable</h1></body></html>";
    assertRealSdkEntraResponseMapped(
        "client-503-html-token",
        ctx,
        503,
        new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "text/html"),
        html503,
        ErrorCode.UNAVAILABLE);

    // 6. Entra discovery endpoint HTML 503 -> MSAL INVALID_JSON -> UNAVAILABLE
    AtomicInteger discoveryCalls = new AtomicInteger();
    HttpClient discoveryHtml503HttpClient =
        request -> {
          if (request.getUrl().getPath().contains("/discovery/instance")) {
            discoveryCalls.incrementAndGet();
          }
          return Mono.just(
              mockHttpResponse(
                  request,
                  503,
                  new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "text/html"),
                  html503));
        };
    AzureCredentialGenerator.DatalakeCredentialGenerator discovery503Generator =
        realSdkNoRetryGenerator(
            "client-503-html-discovery",
            "https://test-discovery-html503.example.com/",
            discoveryHtml503HttpClient);
    assertErrorCodeAndNoSecretLeak(discovery503Generator, ctx, ErrorCode.UNAVAILABLE);
    assertThat(discoveryCalls.get()).isGreaterThanOrEqualTo(1);

    // 7. Network failure contacting Entra token endpoint -> real MsalClientException wrapping
    // IOException -> UNAVAILABLE
    HttpClient ioFailureHttpClient =
        request -> {
          if (request.getUrl().getPath().contains("/discovery/instance")) {
            return Mono.just(
                mockHttpResponse(request, 200, new HttpHeaders(), ENTRA_DISCOVERY_JSON));
          }
          return Mono.error(new IOException("Connection reset while contacting Entra"));
        };
    AzureCredentialGenerator.DatalakeCredentialGenerator ioGenerator =
        realSdkNoRetryGenerator("client-io-err", null, ioFailureHttpClient);
    assertErrorCodeAndNoSecretLeak(ioGenerator, ctx, ErrorCode.UNAVAILABLE);
  }

  private AzureCredentialGenerator.DatalakeCredentialGenerator realSdkNoRetryGenerator(
      String clientId, String authorityHost, HttpClient customHttpClient) {
    // Use real ClientSecretCredentialBuilder + real DataLakeServiceClientBuilder with zero
    // retries so tests exercise the actual pinned MSAL/Azure SDK exception chains without
    // exponential retry sleeps.
    RetryOptions noRetry = new RetryOptions(new FixedDelayOptions(0, Duration.ZERO));
    RequestRetryOptions storageNoRetry =
        new RequestRetryOptions(RetryPolicyType.FIXED, 1, 10, 1L, 1L, null);
    return new AzureCredentialGenerator.DatalakeCredentialGenerator(
        "myaccount.dfs.core.windows.net",
        clock,
        () -> {
          ClientSecretCredentialBuilder builder =
              new ClientSecretCredentialBuilder()
                  .tenantId("tenant-1")
                  .clientId(clientId)
                  .clientSecret(TEST_SECRET)
                  .httpClient(customHttpClient)
                  .retryOptions(noRetry);
          if (authorityHost != null) {
            builder.authorityHost(authorityHost);
          }
          return builder.build();
        },
        (acct, cred) ->
            new DataLakeServiceClientBuilder()
                .httpClient(customHttpClient)
                .retryOptions(storageNoRetry)
                .endpoint("https://" + acct)
                .credential(cred)
                .buildClient());
  }

  private void assertRealSdkEntraResponseMapped(
      String clientId,
      CredentialContext ctx,
      int tokenStatus,
      HttpHeaders tokenHeaders,
      String tokenBody,
      ErrorCode expectedCode) {
    HttpClient fakeEntraHttpClient =
        request -> {
          if (request.getUrl().getPath().contains("/discovery/instance")) {
            return Mono.just(
                mockHttpResponse(request, 200, new HttpHeaders(), ENTRA_DISCOVERY_JSON));
          }
          return Mono.just(mockHttpResponse(request, tokenStatus, tokenHeaders, tokenBody));
        };
    AzureCredentialGenerator.DatalakeCredentialGenerator realSdkGenerator =
        realSdkNoRetryGenerator(clientId, null, fakeEntraHttpClient);
    assertErrorCodeAndNoSecretLeak(realSdkGenerator, ctx, expectedCode);
  }

  private static HttpResponse mockHttpResponse(
      HttpRequest request, int statusCode, HttpHeaders headers, String body) {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    HttpHeaders responseHeaders = new HttpHeaders(headers);
    if (responseHeaders.getValue(HttpHeaderName.CONTENT_TYPE) == null) {
      responseHeaders.set(HttpHeaderName.CONTENT_TYPE, "application/json");
    }
    return new HttpResponse(request) {
      @Override
      public int getStatusCode() {
        return statusCode;
      }

      @Override
      @SuppressWarnings("deprecation")
      public String getHeaderValue(String name) {
        return responseHeaders.getValue(HttpHeaderName.fromString(name));
      }

      @Override
      public HttpHeaders getHeaders() {
        return responseHeaders;
      }

      @Override
      public Flux<ByteBuffer> getBody() {
        return bytes.length == 0 ? Flux.empty() : Flux.just(ByteBuffer.wrap(bytes));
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

  private static void assertErrorCodeAndNoSecretLeak(
      AzureCredentialGenerator.DatalakeCredentialGenerator generator,
      CredentialContext ctx,
      ErrorCode expectedCode) {
    assertThatThrownBy(() -> generator.generate(ctx))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(expectedCode);
              assertThat(e.getErrorMessage()).doesNotContain(TEST_SECRET);
            });
  }

  private static DataLakeStorageException dataLakeStorageException(int status, String errorCode) {
    DataLakeStorageException ex = mock(DataLakeStorageException.class);
    when(ex.getStatusCode()).thenReturn(status);
    when(ex.getErrorCode()).thenReturn(errorCode);
    when(ex.getMessage()).thenReturn("HTTP " + status + " " + errorCode + " " + TEST_SECRET);
    return ex;
  }
}
