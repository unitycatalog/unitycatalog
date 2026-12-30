package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class NormalizedURLTest {

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  void azureRegistrationRejectsUnsupportedStoredSpellings(String scheme) {
    String root = scheme + "://container@account.dfs.core.windows.net/root/";
    for (String path :
        List.of(
            "a%20b",
            "a%25b",
            "a%2Db",
            "a%2db",
            "%2520",
            "a%41",
            "caf%C3%A9",
            "caf%c3%a9",
            // A cloud path is literal, so these are object names, not a separator or a dot segment.
            "a%2Fb",
            "%2e%2e/other")) {
      NormalizedURL location = NormalizedURL.from(root + path);
      location.validateCloudStoragePath();
      assertThat(location.toString()).isEqualTo(root + path);
      assertThatThrownBy(location::validateNewCloudStoragePath)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("must not contain percent escapes");
    }
    assertThatThrownBy(() -> NormalizedURL.from(root + "café").validateNewCloudStoragePath())
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("canonical path escapes");
    assertThatThrownBy(
            () -> NormalizedURL.from(scheme + ":relative/path").validateCloudStoragePath())
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("hierarchical path");
  }

  void assertNormalizedURL(String url, String expected) {
    assertThat(NormalizedURL.from(url).toString()).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          gs://bucket          | true
          gs://bucket/a/b      | true
          gs://                | false
          gs://user@bucket     | false
          gs://bucket:80       | false
          s3://bucket          | false
          abfss://c@a.dfs.core.windows.net | false
          /tmp/data            | false
          """)
  public void testIsGsPath(String url, boolean expected) {
    assertThat(NormalizedURL.isGsPath(url)).isEqualTo(expected);
  }

  @Test
  public void testToStandardizedURIString() {
    assertNormalizedURL("s3://my-bucket///", "s3://my-bucket");
    assertNormalizedURL("s3://my-bucket/", "s3://my-bucket");
    assertNormalizedURL("s3://my-bucket", "s3://my-bucket");
    assertNormalizedURL("s3://my-bucket/my-file", "s3://my-bucket/my-file");
    assertNormalizedURL("s3://my-bucket/my-file/", "s3://my-bucket/my-file");
    assertNormalizedURL("s3://my-bucket/my-file///", "s3://my-bucket/my-file");
    assertNormalizedURL("s3://my-bucket///my-file", "s3://my-bucket/my-file");

    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net///",
        "abfs://my-container@my-storage.dfs.core.windows.net");
    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net/",
        "abfs://my-container@my-storage.dfs.core.windows.net");
    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net",
        "abfs://my-container@my-storage.dfs.core.windows.net");
    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file",
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file");
    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file/",
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file");
    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file///",
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file");
    assertNormalizedURL(
        "abfs://my-container@my-storage.dfs.core.windows.net///my-file",
        "abfs://my-container@my-storage.dfs.core.windows.net/my-file");

    assertNormalizedURL("gs://my-bucket///", "gs://my-bucket");
    assertNormalizedURL("gs://my-bucket/", "gs://my-bucket");
    assertNormalizedURL("gs://my-bucket", "gs://my-bucket");
    assertNormalizedURL("gs://my-bucket/my-file", "gs://my-bucket/my-file");
    assertNormalizedURL("gs://my-bucket/my-file/", "gs://my-bucket/my-file");
    assertNormalizedURL("gs://my-bucket/my-file///", "gs://my-bucket/my-file");
    assertNormalizedURL("gs://my-bucket///my-file", "gs://my-bucket/my-file");

    assertThatThrownBy(() -> NormalizedURL.from("ftp://example.com/file"))
        .isInstanceOf(BaseException.class);

    assertNormalizedURL("file:/tmp/mydir/", "file:///tmp/mydir");
    assertNormalizedURL("file:/tmp/mydir//////", "file:///tmp/mydir");
    assertNormalizedURL("file:/tmp/mydir", "file:///tmp/mydir");
    assertNormalizedURL("file:/tmp//", "file:///tmp");
    assertNormalizedURL("file:/tmp/", "file:///tmp");
    assertNormalizedURL("file:/tmp", "file:///tmp");
    assertNormalizedURL("file://tmp", "file:///tmp");
    assertNormalizedURL("file:///tmp", "file:///tmp");
    assertNormalizedURL("file:////tmp", "file:///tmp");
    assertNormalizedURL("file:/", "file:///");
    assertNormalizedURL("file://///", "file:///");

    assertNormalizedURL("/tmp/mydir/", "file:///tmp/mydir");
    assertNormalizedURL("/tmp/mydir//////", "file:///tmp/mydir");
    assertNormalizedURL("/tmp/mydir", "file:///tmp/mydir");
    assertNormalizedURL("/tmp//", "file:///tmp");
    assertNormalizedURL("/tmp/", "file:///tmp");
    assertNormalizedURL("/tmp", "file:///tmp");
    assertNormalizedURL("//tmp", "file:///tmp");
    assertNormalizedURL("///tmp", "file:///tmp");
    assertNormalizedURL("////tmp", "file:///tmp");
    assertNormalizedURL("/", "file:///");
    assertNormalizedURL("/////", "file:///");

    String uuid = UUID.randomUUID().toString();
    assertNormalizedURL("/tmp/tables/" + uuid, "file:///tmp/tables/" + uuid);

    assertThrows(BaseException.class, () -> NormalizedURL.from(""));
    assertThrows(BaseException.class, () -> NormalizedURL.from("  "));
    assertThat(NormalizedURL.from((String) null)).isNull();
    assertThat(NormalizedURL.from((URI) null)).isNull();
  }

  @Test
  public void testLocalFileURIEscapes() {
    // Escapes that keep one plain path are kept as sent.
    assertNormalizedURL("file:///data/%74", "file:///data/%74");
    assertNormalizedURL("file:///data/my%20table", "file:///data/my%20table");
    assertNormalizedURL("file:///data/a%25b", "file:///data/a%25b");
    assertNormalizedURL("file:///data/a%2e%2eb", "file:///data/a%2e%2eb");
    assertNormalizedURL("file:///data/a%2E%2Eb", "file:///data/a%2E%2Eb");
    // Decoded once, "%252e%252e" is the name "%2e%2e", not "..".
    assertNormalizedURL("file:///data/%252e%252e/x", "file:///data/%252e%252e/x");
    // Without a scheme the path is taken literally: "%2F" is three characters of a name.
    assertNormalizedURL("/data/a%2Fb", "file:///data/a%252Fb");

    // An encoded '/' or NUL, or an encoded dot segment, in either case.
    assertRejected("file:///data/a%2Fb");
    assertRejected("file:///data/a%2fb");
    assertRejected("file:///data/a%2F");
    assertRejected("file:///data/root/%2e%2e/etc");
    assertRejected("file:///data/root/%2E%2E/etc");
    assertRejected("file:///data/root/%2e%2E/etc");
    assertRejected("file:///data/root/.%2e/etc");
    assertRejected("file:///data/root/%2E./etc");
    assertRejected("file:///data/root/%2e/etc");
    assertRejected("file:///data/root/%2e%2e");
    // Plain dot segments collapse, but one above the root is not a plain path, with or without a
    // scheme.
    assertNormalizedURL("file:///data/a/../b", "file:///data/b");
    assertNormalizedURL("/data/a/../b", "file:///data/b");
    assertRejected("file:///../etc");
    assertRejected("file:///data/../../etc");
    assertRejected("/../etc");
    assertRejected("file:///data/a%00b");
    // A host is the first directory of the path, so its escapes and dots count too.
    assertNormalizedURL("file://data/../etc/x", "file:///etc/x");
    assertRejected("file://data%2Froot%2F..%2F..%2Fetc/x");
    assertRejected("file://%2e%2e/etc");
    assertRejected("file://[::1]/x");
    // Not a local path.
    assertRejected("file:///data/t?x=1");
    assertRejected("file:///data/t#frag");
    assertRejected("file:a/b");

    // Cloud locations keep their escapes, since an object key may contain a literal '%'.
    assertNormalizedURL("s3://bucket/a%2Fb", "s3://bucket/a%2Fb");
    assertNormalizedURL("gs://bucket/%2e%2e/x", "gs://bucket/%2e%2e/x");
    assertRejectedWithoutLocation("s3://bucket/t?x");
    assertRejectedWithoutLocation("gs://bucket/t#x");
    assertRejectedWithoutLocation("s3://bucket#x/data");
    assertRejectedWithoutLocation("abfss://container@account.dfs.core.windows.net/t?x");
    assertRejectedWithoutLocation("s3:bucket/t?x");
    assertRejectedWithoutLocation("gs:bucket/t#x");
    assertRejected("s3://bad bucket/x");
  }

  @Test
  public void testFromUriKeepsTheLiteralCloudPath() {
    for (String location : List.of("s3://bucket/team reports", "s3://bucket/team%20reports")) {
      assertThat(NormalizedURL.from(new Path(location).toUri()))
          .isEqualTo(NormalizedURL.from(location));
    }
    for (String uri : List.of("s3://bucket/x?y", "s3://bucket/x#y", "s3:bucket/x", "gs:bucket/x")) {
      assertThatThrownBy(() -> NormalizedURL.from(URI.create(uri)))
          .isInstanceOf(BaseException.class)
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/private?sig=SECRET", "gs://bucket/private#SECRET"})
  void cloudRejectionDoesNotExposeLocation(String location) {
    // A stored row is normalized before the list filter hides it, so the message must not echo it.
    assertThatThrownBy(() -> NormalizedURL.normalize(location))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThatThrownBy(() -> NormalizedURL.normalize(location))
        .hasMessageNotContaining("SECRET")
        .hasMessageNotContaining("bucket/private");
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://", "gs://", "abfss://", "abfs://"})
  public void testCloudLocationWithoutAuthorityIsRejected(String location) {
    assertThatThrownBy(() -> NormalizedURL.from(location))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
  }

  private void assertRejectedWithoutLocation(String url) {
    assertThatThrownBy(() -> NormalizedURL.from(url))
        .isInstanceOf(BaseException.class)
        .hasMessage("Cloud storage location cannot contain '?' or '#'")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  private void assertRejected(String url) {
    assertThatThrownBy(() -> NormalizedURL.from(url))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining(url)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  @ParameterizedTest
  @ValueSource(strings = {"my-bucket", "data.2024", "my_bucket", "Bucket9"})
  public void testGetS3BucketTakesTheBucketAsWritten(String bucket) {
    assertThat(NormalizedURL.from("s3://" + bucket + "/p").getS3Bucket()).isEqualTo(bucket);
    assertThat(NormalizedURL.isS3Path("s3://" + bucket + "/p")).isTrue();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        // No bucket, or one that starts with a character other than a letter or digit.
        "s3:///p",
        "s3://-bucket/p",
        "s3://.bucket/p",
        "s3://_bucket/p",
        // Not a bucket name: a wildcard, an escape, user info or a port.
        "s3://*/p",
        "s3://%62ucket/p",
        "s3://user@bucket/p",
        "s3://bucket:80/p",
        // Not s3://.
        "gs://bucket/p",
        "abfss://container@account.dfs.core.windows.net/p",
        "file:///tmp/p"
      })
  public void testGetS3BucketRefusesAnythingElse(String location) {
    assertThat(NormalizedURL.isS3Path(location)).isFalse();
    NormalizedURL url = NormalizedURL.from(location);
    assertThatThrownBy(url::getS3Bucket)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining(url.toString());
  }

  @Test
  public void testCloudPathRejectsControlCharacters() {
    for (String scheme :
        List.of("s3://bucket/", "gs://bucket/", "abfss://c@a.dfs.core.windows.net/")) {
      for (String c : List.of("\u0000", "\n", "\r", "\t")) {
        assertThatThrownBy(() -> NormalizedURL.from(scheme + "a" + c + "b"))
            .isInstanceOf(BaseException.class)
            .hasMessageContaining("control characters");
      }
      // An escaped control character in a URI is decoded into a raw one.
      assertThatThrownBy(() -> NormalizedURL.from(URI.create(scheme + "a%00b")))
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("control characters");
    }
  }

  @Test
  public void testGetStorageBase() {
    assertThat(NormalizedURL.from("s3://bucket/path").getStorageBase())
        .isEqualTo(NormalizedURL.from("s3://bucket"));
    assertThat(NormalizedURL.from("s3://bucket/path/to/file").getStorageBase())
        .isEqualTo(NormalizedURL.from("s3://bucket"));
    assertThat(NormalizedURL.from("s3://bucket/team reports/t").getStorageBase())
        .isEqualTo(NormalizedURL.from("s3://bucket"));
    assertThat(NormalizedURL.from("gs://bucket/path").getStorageBase())
        .isEqualTo(NormalizedURL.from("gs://bucket"));
    assertThat(
            NormalizedURL.from("abfs://container@account.dfs.core.windows.net/path")
                .getStorageBase())
        .isEqualTo(NormalizedURL.from("abfs://container@account.dfs.core.windows.net"));
    assertThat(
            NormalizedURL.from("abfss://container@account.dfs.core.windows.net/path")
                .getStorageBase())
        .isEqualTo(NormalizedURL.from("abfss://container@account.dfs.core.windows.net"));
  }

  private static Stream<Arguments> cloudLocationsWithLiteralPaths() {
    Stream<Arguments> s3 =
        Stream.of(
                "team%20reports",
                "team%2Freports",
                "team%2F",
                "team%252Freports",
                "caf%C3%A9",
                "café/資料",
                "team+reports",
                "team reports")
            .map(path -> Arguments.of("s3://bucket/" + path, "/" + path));
    // The other schemes take the same path; one row each checks their authority.
    Stream<Arguments> otherSchemes =
        Stream.of(
                "gs://bucket/",
                "abfs://container@account.dfs.core.windows.net/",
                "abfss://container@account.dfs.core.windows.net/")
            .map(base -> Arguments.of(base + "team%20reports", "/team%20reports"));
    return Stream.concat(s3, otherSchemes);
  }

  @ParameterizedTest
  @MethodSource("cloudLocationsWithLiteralPaths")
  public void testStoragePathIsTheLiteralCloudPath(String location, String expectedPath) {
    assertThat(NormalizedURL.from(location).getStoragePath()).isEqualTo(expectedPath);
  }

  @Test
  public void testStoragePathDecodesLocalFileLocation() {
    assertThat(NormalizedURL.from("file:///tmp/team%20reports").getStoragePath())
        .isEqualTo("/tmp/team reports");
    assertThat(NormalizedURL.from("file:///tmp/team%2520reports").getStoragePath())
        .isEqualTo("/tmp/team%20reports");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket",
        "s3://bucket/",
        "s3://bucket///",
        "s3://bucket/.",
        "s3://bucket/a/..",
        "gs://bucket/",
        "abfs://container@account.dfs.core.windows.net/",
        "abfss://container@account.dfs.core.windows.net/"
      })
  public void testIdentifiesCloudStorageRoots(String location) {
    assertThat(NormalizedURL.from(location).isCloudStorageRoot()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket/path",
        "s3://bucket/%2F",
        "s3://bucket/%2f",
        "s3://bucket/%252F",
        "gs://bucket/path",
        "gs://bucket/%2F",
        "abfs://container@account.dfs.core.windows.net/path",
        "abfs://container@account.dfs.core.windows.net/%2F",
        "abfss://container@account.dfs.core.windows.net/path",
        "abfss://container@account.dfs.core.windows.net/%2F",
        "file:///"
      })
  public void testDoesNotIdentifyScopedOrLocalLocationsAsCloudStorageRoots(String location) {
    assertThat(NormalizedURL.from(location).isCloudStorageRoot()).isFalse();
  }
}
