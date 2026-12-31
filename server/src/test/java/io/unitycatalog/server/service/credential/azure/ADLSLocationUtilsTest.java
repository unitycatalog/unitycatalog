package io.unitycatalog.server.service.credential.azure;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.NormalizedURL;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class ADLSLocationUtilsTest {

  private static final String TEST_CONTAINER = "testcontainer";
  private static final String TEST_STORAGE_ACCOUNT = "teststorage";
  // Kelvin sign (U+212A) lowercases to ASCII 'k' under Locale.ROOT.
  private static final char KELVIN_SIGN = 0x212A;

  @Test
  public void testContainerInAuthority() {
    NormalizedURL location =
        NormalizedURL.from(
            format(
                "abfs://%s@%s.dfs.core.windows.net/path/to/files",
                TEST_CONTAINER, TEST_STORAGE_ACCOUNT));

    ADLSLocationUtils.ADLSLocationParts parts = ADLSLocationUtils.parseLocation(location);

    assertThat(parts.container()).isEqualTo(TEST_CONTAINER);
    assertThat(parts.accountName()).isEqualTo(TEST_STORAGE_ACCOUNT);
    assertThat(parts.account()).isEqualTo(format("%s.dfs.core.windows.net", TEST_STORAGE_ACCOUNT));
    assertThat(parts.scheme()).isEqualTo("abfs");
    assertThat(parts.path()).isEqualTo("/path/to/files");
  }

  @Test
  public void testContainerNotInAuthority() {
    NormalizedURL location =
        NormalizedURL.from(
            format("abfs://%s.dfs.core.windows.net/path/to/files", TEST_STORAGE_ACCOUNT));

    ADLSLocationUtils.ADLSLocationParts parts = ADLSLocationUtils.parseLocation(location);

    assertThat(parts.container()).isNull();
    assertThat(parts.accountName()).isEqualTo(TEST_STORAGE_ACCOUNT);
    assertThat(parts.account()).isEqualTo(format("%s.dfs.core.windows.net", TEST_STORAGE_ACCOUNT));
    assertThat(parts.scheme()).isEqualTo("abfs");
  }

  @ParameterizedTest
  @CsvSource({
    "abfs://test-bucket0/table, , test-bucket0, test-bucket0",
    "abfss://c@myacct.z01.dfs.storage.azure.net/table, c, myacct.z01.dfs.storage.azure.net, myacct",
    "abfss://ws@onelake.dfs.fabric.microsoft.com/lh, ws, onelake.dfs.fabric.microsoft.com, onelake",
    "abfss://c@acct.dfs.local.azurestack.external/t, c, acct.dfs.local.azurestack.external, acct"
  })
  public void testBasicParseLocationAllowsNonStandardAndContainerLessHosts(
      String rawUrl, String expectedContainer, String expectedAccount, String expectedAccountName) {
    ADLSLocationUtils.ADLSLocationParts parts =
        ADLSLocationUtils.parseLocation(NormalizedURL.from(rawUrl));

    assertThat(parts.container()).isEqualTo(expectedContainer);
    assertThat(parts.account()).isEqualTo(expectedAccount);
    assertThat(parts.accountName()).isEqualTo(expectedAccountName);
  }

  @Test
  public void testBasicParseLocationPreservesOriginalHostCase() {
    NormalizedURL location =
        NormalizedURL.from("abfss://testcontainer@MyAccount.dfs.CORE.WINDOWS.NET/path/to/files");

    ADLSLocationUtils.ADLSLocationParts parts = ADLSLocationUtils.parseLocation(location);

    assertThat(parts.container()).isEqualTo("testcontainer");
    assertThat(parts.account()).isEqualTo("MyAccount.dfs.CORE.WINDOWS.NET");
    assertThat(parts.accountName()).isEqualTo("MyAccount");
    assertThat(parts.canonicalAccount()).isEqualTo("myaccount.dfs.core.windows.net");
    assertThat(parts.canonicalAccountName()).isEqualTo("myaccount");
  }

  @Test
  public void testMissingAuthorityRejected() {
    // An abfs URL with no authority (e.g. "abfs:///path") is accepted by NormalizedURL but has a
    // null URI authority. Both parseLocation and parseDatalakeLocation must reject it cleanly with
    // INVALID_ARGUMENT rather than throwing a raw NullPointerException.
    NormalizedURL location = NormalizedURL.from("abfs:///path/to/files");

    assertThatThrownBy(() -> ADLSLocationUtils.parseLocation(location))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("missing authority")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertInvalidDatalakeArgument(location);
  }

  @ParameterizedTest
  @CsvSource({
    "abfs, testcontainer, teststorage.dfs.core.windows.net, teststorage",
    "abfss, c, a.dfs.core.windows.net, a",
    "abfss, test-container, test-bucket0.dfs.core.windows.net, test-bucket0",
    "abfss, c, myaccount.z13.dfs.storage.azure.net, myaccount",
    "abfs, container, test-acct.z00.dfs.storage.azure.net, test-acct"
  })
  public void testValidPublicAzureDfsLocations(
      String scheme, String container, String expectedAccount, String expectedAccountName) {
    NormalizedURL location =
        NormalizedURL.from(format("%s://%s@%s/path/to/files", scheme, container, expectedAccount));

    ADLSLocationUtils.ADLSLocationParts parts = ADLSLocationUtils.parseDatalakeLocation(location);

    assertThat(parts.scheme()).isEqualTo(scheme);
    assertThat(parts.container()).isEqualTo(container);
    assertThat(parts.account()).isEqualTo(expectedAccount);
    assertThat(parts.accountName()).isEqualTo(expectedAccountName);
    assertThat(parts.path()).isEqualTo("/path/to/files");
  }

  static Stream<String> mixedCaseAndNonAsciiUrls() {
    return Stream.of(
        "abfss://testcontainer@MyAccount.dfs.core.windows.net/a/b",
        "abfss://testcontainer@myaccount.DFS.CORE.WINDOWS.NET/a/b",
        "abfss://testcontainer@MyAccount.z13.dfs.storage.azure.net/a/b",
        "abfss://testcontainer@my" + KELVIN_SIGN + "acct.dfs.core.windows.net/a/b");
  }

  @ParameterizedTest
  @MethodSource("mixedCaseAndNonAsciiUrls")
  public void testMixedCaseAndNonAsciiHostsRejected(String rawUrl) {
    NormalizedURL location = NormalizedURL.from(rawUrl);

    assertThatThrownBy(() -> ADLSLocationUtils.parseDatalakeLocation(location))
        .as("URL: %s", rawUrl)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(e.getErrorMessage()).contains("lowercase ASCII");
            });
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        // Missing or empty container
        "abfs://teststorage.dfs.core.windows.net/path/to/files",
        "abfss://@teststorage.dfs.core.windows.net/path/to/files",
        // Multiple '@' signs
        "abfss://a@b@teststorage.dfs.core.windows.net/path",
        // Embedded credentials and explicit ports
        "abfss://user:secretpass@teststorage.dfs.core.windows.net/path",
        "abfss://container@teststorage.dfs.core.windows.net:443/path",
        // Percent-encoded authority characters
        "abfss://container%40evil@teststorage.dfs.core.windows.net/path",
        // Blob endpoint instead of DFS endpoint
        "abfss://container@teststorage.blob.core.windows.net/path",
        "abfss://container@teststorage.blob.core.usgovcloudapi.net/path",
        "abfss://container@myaccount.z13.blob.storage.azure.net/path",
        // Malformed DNS zone endpoints
        "abfss://container@myaccount.z1.dfs.storage.azure.net/path",
        "abfss://container@myaccount.z123.dfs.storage.azure.net/path",
        "abfss://container@sub.myaccount.z13.dfs.storage.azure.net/path",
        // Sovereign clouds (unsupported: public Azure DFS only)
        "abfss://container@teststorage.dfs.core.usgovcloudapi.net/path",
        "abfss://container@teststorage.dfs.core.chinacloudapi.cn/path",
        // Non-Azure / spoofed hosts (SSRF / Entra bearer token theft vectors)
        "abfss://container@teststorage/path",
        "abfss://container@myaccount.attacker.com/path",
        "abfss://container@myaccount.dfs.core.windows.net.attacker.com/path",
        "abfss://container@sub.myaccount.dfs.core.windows.net/path",
        "abfss://container@.dfs.core.windows.net/path",
        // Invalid container or account labels
        "abfss://-bad@teststorage.dfs.core.windows.net/path",
        "abfss://bad-@teststorage.dfs.core.windows.net/path",
        "abfss://container@-bad.dfs.core.windows.net/path",
        "abfss://container@bad-.dfs.core.windows.net/path",
        // Query, fragment, and unnormalized / encoded ambiguous paths
        "abfss://container@teststorage.dfs.core.windows.net/path?sv=2020-02-10",
        "abfss://container@teststorage.dfs.core.windows.net/path#frag",
        "abfss://container@teststorage.dfs.core.windows.net/../escape",
        "abfss://container@teststorage.dfs.core.windows.net/dir/%2e%2e/escape",
        "abfss://container@teststorage.dfs.core.windows.net/dir/%2e/same",
        "abfss://container@teststorage.dfs.core.windows.net/dir/a%2fb",
        // Non-ABFS schemes
        "s3://bucket/path",
        "gs://bucket/path"
      })
  public void testInvalidDatalakeLocationsRejected(String rawUrl) {
    NormalizedURL location = NormalizedURL.from(rawUrl);
    assertInvalidDatalakeArgument(location);
  }

  @Test
  public void testEmbeddedPasswordNotEchoedInErrorMessage() {
    NormalizedURL location =
        NormalizedURL.from("abfss://user:super-secret-pw@teststorage.dfs.core.windows.net/path");

    assertThatThrownBy(() -> ADLSLocationUtils.parseDatalakeLocation(location))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(e.getErrorMessage()).doesNotContain("super-secret-pw");
            });
  }

  @Test
  public void testIsAbfssDatalakePath() {
    assertThat(
            ADLSLocationUtils.isAbfssDatalakePath(
                "abfss://container@teststorage.dfs.core.windows.net/path"))
        .isTrue();
    assertThat(
            ADLSLocationUtils.isAbfssDatalakePath(
                "abfss://container@teststorage.z01.dfs.storage.azure.net/path"))
        .isTrue();
    assertThat(
            ADLSLocationUtils.isAbfssDatalakePath(
                "ABFSS://container@teststorage.z01.dfs.storage.azure.net/path"))
        .isFalse();
    assertThat(
            ADLSLocationUtils.isAbfssDatalakePath(
                "abfs://container@teststorage.dfs.core.windows.net/path"))
        .isFalse();
    assertThat(
            ADLSLocationUtils.isAbfssDatalakePath(
                "abfss://container@teststorage.blob.core.windows.net/path"))
        .isFalse();
    assertThat(ADLSLocationUtils.isAbfssDatalakePath("s3://bucket/path")).isFalse();
    assertThat(ADLSLocationUtils.isAbfssDatalakePath("gs://bucket/path")).isFalse();
    assertThat(ADLSLocationUtils.isAbfssDatalakePath("not a url")).isFalse();
    assertThat(ADLSLocationUtils.isAbfssDatalakePath(null)).isFalse();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "abfss://container@account.dfs.core.windows.net/my%20data",
        "abfss://container@account.dfs.core.windows.net/dat%61"
      })
  public void testStoredPercentEscapedPathsStillParse(String rawUrl) {
    NormalizedURL location = NormalizedURL.from(rawUrl);

    ADLSLocationUtils.ADLSLocationParts parts = ADLSLocationUtils.parseDatalakeLocation(location);

    assertThat(parts.path()).isEqualTo(location.toUri().getPath());
    assertThat(ADLSLocationUtils.isAbfssDatalakePath(rawUrl)).isTrue();
  }

  private static void assertInvalidDatalakeArgument(NormalizedURL location) {
    assertThatThrownBy(() -> ADLSLocationUtils.parseDatalakeLocation(location))
        .as("URL: %s", location)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
  }
}
