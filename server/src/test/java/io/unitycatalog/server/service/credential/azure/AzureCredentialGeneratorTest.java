package io.unitycatalog.server.service.credential.azure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.util.Context;
import com.azure.storage.common.sas.SasProtocol;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.UserDelegationKey;
import com.azure.storage.file.datalake.sas.DataLakeServiceSasSignatureValues;
import com.azure.storage.file.datalake.sas.PathSasPermission;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class AzureCredentialGeneratorTest {

  private static final Instant T0 = Instant.parse("2026-06-01T12:00:00Z");
  private static final String TEST_UDK_VALUE =
      Base64.getEncoder()
          .encodeToString("unit-test-user-delegation-key-32".getBytes(StandardCharsets.UTF_8));

  private Clock clock;
  private HttpClient httpClient;
  private TokenCredential tokenCredential;

  @BeforeEach
  void setUp() {
    clock = Clock.fixed(T0, ZoneOffset.UTC);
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

    OffsetDateTime expectedStart = T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC);
    OffsetDateTime expectedExpiry = T0.plus(Duration.ofMinutes(50)).atOffset(ZoneOffset.UTC);
    UserDelegationKey udk = fakeUdk("oid-1", expectedStart, expectedExpiry);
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

    ArgumentCaptor<OffsetDateTime> startCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
    ArgumentCaptor<OffsetDateTime> expiryCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
    verify(client, times(1)).getUserDelegationKey(startCaptor.capture(), expiryCaptor.capture());
    assertThat(startCaptor.getValue().toInstant()).isEqualTo(expectedStart.toInstant());
    assertThat(expiryCaptor.getValue().toInstant()).isEqualTo(expectedExpiry.toInstant());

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

    // Encoded space path: must pass decoded directory ("warehouse/a b") so the SAS signs the real
    // ADLS path rather than a literal "%20".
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
    verify(spiedFs).getDirectoryClient("warehouse/a b");
    assertThat(spaceParams.get("sig"))
        .isEqualTo(
            computeReferenceSignature(
                account,
                "container",
                "warehouse/a b",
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
                "warehouse/a%20b",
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
                T0.plus(Duration.ofMinutes(50)).atOffset(ZoneOffset.UTC)))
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
  void testShortLivedUdkCapsSasExpiryAndReturnedExpiration() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    Instant shortExpiry = T0.plus(Duration.ofMinutes(20));
    doReturn(
            fakeUdk(
                "oid-short-1",
                T0.minus(Duration.ofMinutes(10)).atOffset(ZoneOffset.UTC),
                shortExpiry.atOffset(ZoneOffset.UTC)))
        .when(client)
        .getUserDelegationKey(any(), any());

    AzureCredentialGenerator.DatalakeCredentialGenerator generator =
        generatorForClient(account, client);

    AzureCredential cred =
        generator.generate(context("abfss://c@" + account + "/t", CredentialContext.READ_ONLY));
    Map<String, String> params = parseSasParams(cred.getSasToken());
    assertThat(params).containsEntry("skoid", "oid-short-1");
    assertThat(OffsetDateTime.parse(params.get("se")).toInstant()).isEqualTo(shortExpiry);
    assertThat(cred.getExpirationTimeInEpochMillis()).isEqualTo(shortExpiry.toEpochMilli());
  }

  @Test
  void testExpiredAndNullUdkRejectedWithInternal() {
    String account = "myaccount.dfs.core.windows.net";
    DataLakeServiceClient client = spyRealServiceClient(account);
    doReturn(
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
            // Null key
            null)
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
    verify(client, times(4)).getUserDelegationKey(any(), any());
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
}
