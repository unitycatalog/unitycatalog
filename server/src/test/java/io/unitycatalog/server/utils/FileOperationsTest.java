package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.azure.core.http.rest.PagedIterable;
import com.azure.storage.file.datalake.DataLakeDirectoryClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.models.PathItem;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsCredentials;
import io.unitycatalog.server.model.AzureUserDelegationSAS;
import io.unitycatalog.server.model.ExternalLocationSettings;
import io.unitycatalog.server.model.GcpOauthToken;
import io.unitycatalog.server.model.S3CompatibleSettings;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.FileOperationsImpl;
import io.unitycatalog.server.persist.utils.InterruptiblePrefixOperations;
import io.unitycatalog.server.persist.utils.SimpleLocalFileIO;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import lombok.SneakyThrows;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.azure.adlsv2.ADLSFileIO;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class FileOperationsTest {
  private static final UUID RESOURCE_ID = UUID.randomUUID();

  @TempDir Path rootBase;

  @SneakyThrows
  @Test
  public void testCreateStorageLocationDirAtALinkIsRejectedButNotUnderOne() {
    Path outside = Files.createDirectories(rootBase.resolve("outside"));
    Path link = Files.createSymbolicLink(rootBase.resolve("link"), outside);

    // The location is a link, e.g. a replaced table directory.
    assertThatThrownBy(
            () -> FileOperations.createStorageLocationDir(NormalizedURL.from(link.toUri())))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("symbolic link")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.PERMISSION_DENIED);

    // Ancestors are not checked, as for SimpleLocalFileIO, so a location under a linked directory
    // is created.
    FileOperations.createStorageLocationDir(NormalizedURL.from(link.resolve("table").toUri()));
    assertThat(outside.resolve("table")).isDirectory();
  }

  @SneakyThrows
  @Test
  public void testModelDirectory() {
    // Test model directory creation with a given storage root
    NormalizedURL parentStorageLocation = NormalizedURL.from(rootBase.toString());
    UUID modelId = UUID.randomUUID();
    NormalizedURL modelPathUri =
        ExternalLocationUtils.getManagedLocationForModel(parentStorageLocation, modelId);
    assertThat(modelPathUri.toString()).isEqualTo(parentStorageLocation + "/models/" + modelId);

    FileOperations.createStorageLocationDir(modelPathUri);
    FileOperations.deleteDirectory(modelPathUri);
  }

  @SneakyThrows
  @Test
  public void testDeleteDirectoryRemovesNestedFilesAndDirs() {
    // Populate a directory with nested files and subdirectories, then verify deleteDirectory
    // removes the entire tree (files and the emptied directories, bottom-up).
    Path dir = rootBase.resolve("table-" + UUID.randomUUID());
    Path nested = dir.resolve("sub/deeper");
    Files.createDirectories(nested);
    Files.writeString(dir.resolve("_metadata.json"), "{}");
    Files.writeString(dir.resolve("sub/part-0.parquet"), "data");
    Files.writeString(nested.resolve("part-1.parquet"), "data");

    FileOperations.deleteDirectory(NormalizedURL.from(dir.toString()));

    // The whole tree must be gone: nested files, the intermediate directories, and the root.
    assertThat(Files.exists(nested.resolve("part-1.parquet"))).isFalse();
    assertThat(Files.exists(dir.resolve("sub/part-0.parquet"))).isFalse();
    assertThat(Files.exists(nested)).isFalse();
    assertThat(Files.exists(dir.resolve("sub"))).isFalse();
    assertThat(Files.exists(dir)).isFalse();
  }

  @SneakyThrows
  @Test
  public void testDeletePrefixOnMissingDirectorySucceeds() {
    NormalizedURL missing =
        NormalizedURL.from(rootBase.resolve("does-not-exist-" + UUID.randomUUID()).toString());
    assertThatCode(() -> SimpleLocalFileIO.deleteDirectory(missing.toString()))
        .doesNotThrowAnyException();
  }

  @SneakyThrows
  @Test
  public void testListPrefixReturnsRegularFilesOnly() {
    // listPrefix must recurse into subdirectories, return every regular file, and exclude the
    // directories themselves (per the Iceberg FileInfo listing contract).
    Path dir = rootBase.resolve("table-" + UUID.randomUUID());
    Files.createDirectories(dir.resolve("sub"));
    Files.writeString(dir.resolve("a.json"), "a");
    Files.writeString(dir.resolve("sub/b.parquet"), "bb");

    List<String> listed;
    try (CloseableIterable<FileInfo> files =
        new SimpleLocalFileIO(dir).listPrefix(dir.toUri().toString())) {
      listed =
          StreamSupport.stream(files.spliterator(), false)
              .map(FileInfo::location)
              .collect(Collectors.toList());
    }

    // Both files are present; neither the prefix dir nor "sub" appears in the listing.
    assertThat(listed)
        .containsExactlyInAnyOrder(
            dir.resolve("a.json").toUri().toString(),
            dir.resolve("sub/b.parquet").toUri().toString());
  }

  @SneakyThrows
  @Test
  public void testListPrefixReportsSize() {
    Path dir = rootBase.resolve("table-" + UUID.randomUUID());
    Files.createDirectories(dir);
    Files.writeString(dir.resolve("a.json"), "hello");

    try (CloseableIterable<FileInfo> files =
        new SimpleLocalFileIO(dir).listPrefix(dir.toUri().toString())) {
      List<FileInfo> infos =
          StreamSupport.stream(files.spliterator(), false).collect(Collectors.toList());
      assertThat(infos).hasSize(1);
      assertThat(infos.get(0).size()).isEqualTo(5L);
    }
  }

  @SneakyThrows
  @Test
  public void testDeleteFilesDeletesListedFilesOnly() {
    Path dir = rootBase.resolve("table-" + UUID.randomUUID());
    Files.createDirectories(dir);
    Path a = dir.resolve("a.json");
    Path b = dir.resolve("b.json");
    Files.writeString(a, "a");
    Files.writeString(b, "b");

    new SimpleLocalFileIO(dir).deleteFiles(List.of(a.toUri().toString()));

    assertThat(Files.exists(a)).isFalse();
    assertThat(Files.exists(b)).isTrue();
  }

  @SneakyThrows
  @Test
  public void testDeleteFilesThrowsBulkFailureWhenAnyFails() {
    Path dir = rootBase.resolve("table-" + UUID.randomUUID());
    Files.createDirectories(dir);
    Path existing = dir.resolve("a.json");
    Files.writeString(existing, "a");
    String missing = dir.resolve("missing.json").toUri().toString();

    // One deletable + one nonexistent path: the batch must surface a BulkDeletionFailureException,
    // and the deletable file is still removed.
    assertThatThrownBy(
            () ->
                new SimpleLocalFileIO(dir)
                    .deleteFiles(List.of(existing.toUri().toString(), missing)))
        .isInstanceOf(BulkDeletionFailureException.class);
    assertThat(Files.exists(existing)).isFalse();
  }

  @Test
  public void testGetFileIOConfigLocalPathIsEmptyButStillVends() {
    // Local paths get an empty config. They still go to the vendor once, so an audited vendor
    // records the access.
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));
    NormalizedURL path = NormalizedURL.from("file:///tmp/some/table");

    Map<String, String> config = fileOps.getFileIOConfig(path);

    assertThat(config).isEmpty();
    verify(vendor).vendCredential(path, CredentialContext.READ_ONLY, CredentialUse.CLIENT);
  }

  @Test
  public void testGetFileIOConfigS3() {
    // Region for the bucket comes from server properties; credentials from the vendor.
    Properties props = new Properties();
    props.setProperty("s3.bucketPath.0", "s3://my-bucket");
    props.setProperty("s3.region.0", "us-west-2");
    props.setProperty("s3.awsRoleArn.0", "arn:aws:iam::123456789012:role/test");
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("AKIA")
                        .secretAccessKey("secret")
                        .sessionToken("token"))
                .expirationTime(12345L));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(props));

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("s3://my-bucket/table"));

    assertThat(config)
        .containsEntry(S3FileIOProperties.ACCESS_KEY_ID, "AKIA")
        .containsEntry(S3FileIOProperties.SECRET_ACCESS_KEY, "secret")
        .containsEntry(S3FileIOProperties.SESSION_TOKEN, "token")
        .containsEntry(AwsClientProperties.CLIENT_REGION, "us-west-2")
        .containsEntry(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS, "12345")
        // This overload builds config for the server's own FileIO, which has no catalog URI to
        // resolve a refresh endpoint against.
        .doesNotContainKey(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT)
        // AWS S3: the SDK resolves the endpoint and addressing style itself.
        .doesNotContainKey(S3FileIOProperties.ENDPOINT)
        .doesNotContainKey(S3FileIOProperties.PATH_STYLE_ACCESS);
  }

  @Test
  public void testGetFileIOConfigS3OmitsExpiryWhenNull() {
    Properties props = new Properties();
    props.setProperty("s3.bucketPath.0", "s3://my-bucket");
    props.setProperty("s3.region.0", "us-west-2");
    props.setProperty("s3.awsRoleArn.0", "arn:aws:iam::123456789012:role/test");
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("AKIA")
                        .secretAccessKey("secret")
                        .sessionToken("token")));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(props));

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("s3://my-bucket/table"));

    assertThat(config).doesNotContainKey(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS);
  }

  @Test
  public void testGetFileIOConfigCarriesRefreshEndpointForEveryCloud() {
    // A client that is handed an expiring credential needs both the expiry and somewhere to renew,
    // under each cloud's own property names.
    Properties props = new Properties();
    props.setProperty("s3.bucketPath.0", "s3://my-bucket");
    props.setProperty("s3.region.0", "us-west-2");
    props.setProperty("s3.awsRoleArn.0", "arn:aws:iam::123456789012:role/test");
    String endpoint = "v1/catalogs/c/namespaces/n/tables/t/credentials";

    Map<TemporaryCredentials, Map.Entry<String, Map<String, String>>> cases = new LinkedHashMap<>();
    cases.put(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials()
                    .accessKeyId("AKIA")
                    .secretAccessKey("secret")
                    .sessionToken("token"))
            .expirationTime(12345L),
        Map.entry(
            "s3://my-bucket/table",
            Map.of(
                S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS,
                "12345",
                AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT,
                endpoint)));
    cases.put(
        new TemporaryCredentials()
            .gcpOauthToken(new GcpOauthToken().oauthToken("gcs-token"))
            .expirationTime(12345L),
        Map.entry(
            "gs://my-bucket/table",
            Map.of(
                GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT,
                "12345",
                GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT,
                endpoint)));
    cases.put(
        new TemporaryCredentials()
            .azureUserDelegationSas(new AzureUserDelegationSAS().sasToken("sas-token"))
            .expirationTime(12345L),
        Map.entry(
            "abfs://container@myaccount.dfs.core.windows.net/table",
            Map.of(
                AzureProperties.ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX
                    + "myaccount.dfs.core.windows.net",
                "12345",
                AzureProperties.ADLS_REFRESH_CREDENTIALS_ENDPOINT,
                endpoint)));

    cases.forEach(
        (credential, expected) -> {
          StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
          when(vendor.vendCredential(any(), any(), any())).thenReturn(credential);
          FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(props));

          assertThat(
                  fileOps.getFileIOConfig(
                      NormalizedURL.from(expected.getKey()),
                      CredentialContext.READ_ONLY,
                      Optional.of(endpoint)))
              .containsAllEntriesOf(expected.getValue());
        });
  }

  @Test
  public void testGetFileIOConfigGcsIncludesExpiry() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    // The config is handed to a client, so the credential is labeled CLIENT.
    when(vendor.vendCredential(any(), any(), eq(CredentialUse.CLIENT)))
        .thenReturn(
            new TemporaryCredentials()
                .gcpOauthToken(new GcpOauthToken().oauthToken("gcs-token"))
                .expirationTime(12345L));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("gs://my-bucket/table"));

    assertThat(config)
        .containsEntry(GCPProperties.GCS_OAUTH2_TOKEN, "gcs-token")
        .containsEntry(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, "12345");
  }

  @Test
  public void testGetFileIOConfigGcsOmitsExpiryWhenNull() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials().gcpOauthToken(new GcpOauthToken().oauthToken("gcs-token")));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("gs://my-bucket/table"));

    assertThat(config).containsEntry(GCPProperties.GCS_OAUTH2_TOKEN, "gcs-token");
    assertThat(config).doesNotContainKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
  }

  @Test
  public void testGetFileIOConfigAdls() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .azureUserDelegationSas(new AzureUserDelegationSAS().sasToken("sas-token")),
            new TemporaryCredentials()
                .azureUserDelegationSas(new AzureUserDelegationSAS().sasToken("sas-token"))
                .expirationTime(12345L));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    Map<String, String> config =
        fileOps.getFileIOConfig(
            NormalizedURL.from("abfs://container@myaccount.dfs.core.windows.net/table"));

    assertThat(config)
        .containsEntry(
            AzureProperties.ADLS_SAS_TOKEN_PREFIX + "myaccount.dfs.core.windows.net", "sas-token")
        .doesNotContainKey(
            AzureProperties.ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX + "myaccount.dfs.core.windows.net");

    // Preserve original host case and include expiration timestamp when present.
    Map<String, String> mixedCaseConfig =
        fileOps.getFileIOConfig(
            NormalizedURL.from("abfss://container@myaccount.dfs.CORE.WINDOWS.NET/table"));

    assertThat(mixedCaseConfig)
        .containsEntry(
            AzureProperties.ADLS_SAS_TOKEN_PREFIX + "myaccount.dfs.CORE.WINDOWS.NET", "sas-token")
        .containsEntry(
            AzureProperties.ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX + "myaccount.dfs.CORE.WINDOWS.NET",
            "12345");
  }

  @Test
  public void testGetFileIOConfigCloudWithUnrecognizedCredentialThrows() {
    // A cloud scheme that vends no recognized credential type must fail loudly rather than
    // silently returning a credential-less config.
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any())).thenReturn(new TemporaryCredentials());
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    assertThatThrownBy(() -> fileOps.getFileIOConfig(NormalizedURL.from("gs://my-bucket/table")))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("No recognized storage credential");
  }

  @Test
  public void testGetFileIOForLocalPathReturnsSimpleLocalFileIO() {
    // Local paths must not be vended and must resolve to SimpleLocalFileIO (no ResolvingFileIO,
    // which would require hadoop-client-runtime for the file:// scheme).
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    try (FileIO fileIO = fileOps.getFileIO(NormalizedURL.from("file:///tmp/some/table"))) {
      assertThat(fileIO).isInstanceOf(SimpleLocalFileIO.class);
    }
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  @SneakyThrows
  @Test
  public void testGetFileIOForLocalPathReadsThroughReturnedFileIO() {
    // End-to-end: getFileIO returns a working local FileIO that can read a real file.
    Path file = rootBase.resolve("data-" + UUID.randomUUID() + ".txt");
    Files.writeString(file, "hello world");

    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    try (FileIO fileIO = fileOps.getFileIO(NormalizedURL.from(file.toUri().toString()))) {
      InputFile input = fileIO.newInputFile(file.toUri().toString());
      assertThat(input.getLength()).isEqualTo("hello world".length());
    }
  }

  @SneakyThrows
  @Test
  public void testGetFileIOForLocalPathWritesThroughReturnedFileIO() {
    Path file = rootBase.resolve("metadata-" + UUID.randomUUID() + ".json");
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    try (FileIO fileIO = fileOps.getFileIO(NormalizedURL.from(file.toUri().toString()))) {
      OutputFile output = fileIO.newOutputFile(file.toUri().toString());
      try (PositionOutputStream stream = output.createOrOverwrite()) {
        stream.write("{\"table\":true}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
    }
    assertThat(Files.readString(file)).isEqualTo("{\"table\":true}");
  }

  @Test
  public void testGetFileIOForCloudPathReturnsResolvingFileIO() {
    // Cloud paths route through a credential-vended ResolvingFileIO.
    Properties props = new Properties();
    props.setProperty("s3.bucketPath.0", "s3://my-bucket");
    props.setProperty("s3.region.0", "us-west-2");
    props.setProperty("s3.awsRoleArn.0", "arn:aws:iam::123456789012:role/test");
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), eq(CredentialUse.SERVER)))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("AKIA")
                        .secretAccessKey("secret")
                        .sessionToken("token")));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(props));

    try (FileIO fileIO = fileOps.getFileIO(NormalizedURL.from("s3://my-bucket/table"))) {
      assertThat(fileIO).isInstanceOf(ResolvingFileIO.class);
      // Builds the real S3 client (no request is sent), which loads the SDK HTTP client that
      // S3FileIO selects by default; this fails if that client is missing from the classpath.
      assertThatCode(() -> fileIO.newOutputFile("s3://my-bucket/table/metadata.json"))
          .doesNotThrowAnyException();
    }
  }

  @Test
  public void testGetCleanupFileIOUsesConfiguredBucketRegion() {
    Properties props = new Properties();
    props.setProperty("s3.bucketPath.0", "s3://my-bucket");
    props.setProperty("s3.region.0", "us-west-2");
    props.setProperty("s3.awsRoleArn.0", "arn:aws:iam::123456789012:role/test");
    props.setProperty("aws.region", "us-east-1");
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("AKIA")
                        .secretAccessKey("secret")
                        .sessionToken("token")));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(props));
    NormalizedURL path = NormalizedURL.from("s3://my-bucket/tables/" + UUID.randomUUID());

    String prefix = path + "/";
    S3Client s3Client = mock(S3Client.class, CALLS_REAL_METHODS);
    doReturn(DeleteObjectsResponse.builder().build())
        .when(s3Client)
        .deleteObjects(any(DeleteObjectsRequest.class));
    DeleteObjectsRequest expectedDelete =
        DeleteObjectsRequest.builder()
            .bucket("my-bucket")
            .delete(
                d -> d.objects(o -> o.key(prefix.substring("s3://my-bucket/".length()) + "data")))
            .build();
    try (MockedConstruction<S3FileIO> s3Files =
        mockConstruction(
            S3FileIO.class,
            (s3, context) -> {
              doAnswer(
                      invocation -> {
                        when(s3.properties()).thenReturn(invocation.getArgument(0));
                        return null;
                      })
                  .when(s3)
                  .initialize(any());
              when(s3.client(prefix)).thenReturn(s3Client);
              when(s3.listPrefix(prefix)).thenReturn(List.of(new FileInfo(prefix + "data", 1, 1)));
            })) {
      for (int attempt = 0; attempt < 2; attempt++) {
        Map<String, String> expectedConfig;
        try (SupportsPrefixOperations fileIO =
            fileOps.getCleanupFileIO(path, RESOURCE_ID, CooperativeDeadline.NO_DEADLINE)) {
          assertThat(fileIO).isInstanceOf(InterruptiblePrefixOperations.class);
          assertThat(fileIO.properties())
              .doesNotContainKey(HttpClientProperties.APACHE_SOCKET_TIMEOUT_MS)
              .containsEntry(AwsClientProperties.CLIENT_REGION, "us-west-2")
              .containsEntry(S3FileIOProperties.ACCESS_KEY_ID, "AKIA")
              .containsEntry(S3FileIOProperties.SECRET_ACCESS_KEY, "secret")
              .containsEntry(S3FileIOProperties.SESSION_TOKEN, "token");
          expectedConfig = fileIO.properties();
          fileIO.deletePrefix(prefix);
        }
        assertThat(s3Files.constructed()).hasSize(attempt + 1);
        S3FileIO s3 = s3Files.constructed().get(attempt);
        verify(s3)
            .initialize(
                argThat(config -> config.entrySet().containsAll(expectedConfig.entrySet())));
        verify(s3).listPrefix(prefix);
        verify(s3Client, times(attempt + 1)).deleteObjects(expectedDelete);
        verify(s3, never()).deleteFiles(any());
        verify(s3, never()).deleteFile(any(String.class));
        verify(s3).close();
      }
    }

    verify(vendor, times(2))
        .vendCredential(path, CredentialContext.READ_WRITE, CredentialUse.cleanup(RESOURCE_ID));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testGetCleanupFileIOForGcsUsesFreshCredentials() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    long expiration = 1900000000000L;
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .gcpOauthToken(new GcpOauthToken().oauthToken("first-token"))
                .expirationTime(expiration),
            new TemporaryCredentials()
                .gcpOauthToken(new GcpOauthToken().oauthToken("second-token"))
                .expirationTime(expiration));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));
    NormalizedURL path = NormalizedURL.from("gs://bucket/tables/" + UUID.randomUUID());
    String prefix = path + "/";

    Storage storage = mock(Storage.class);
    StorageBatch batch = mock(StorageBatch.class);
    BlobId expectedDelete = BlobId.of("bucket", prefix.substring("gs://bucket/".length()) + "data");
    when(storage.batch()).thenReturn(batch);
    when(batch.delete(expectedDelete)).thenReturn(mock(StorageBatchResult.class));
    try (MockedConstruction<GCSFileIO> gcsFiles =
        mockConstruction(
            GCSFileIO.class,
            (gcs, context) -> {
              doAnswer(
                      invocation -> {
                        when(gcs.properties()).thenReturn(invocation.getArgument(0));
                        return null;
                      })
                  .when(gcs)
                  .initialize(any());
              when(gcs.client(prefix)).thenReturn(storage);
              when(gcs.listPrefix(prefix)).thenReturn(List.of(new FileInfo(prefix + "data", 1, 1)));
            })) {
      List<String> tokens = List.of("first-token", "second-token");
      for (int attempt = 0; attempt < tokens.size(); attempt++) {
        Map<String, String> expectedConfig =
            Map.of(
                GCPProperties.GCS_OAUTH2_TOKEN, tokens.get(attempt),
                GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, Long.toString(expiration));
        try (SupportsPrefixOperations fileIO =
            fileOps.getCleanupFileIO(path, RESOURCE_ID, CooperativeDeadline.NO_DEADLINE)) {
          assertThat(fileIO).isInstanceOf(InterruptiblePrefixOperations.class);
          assertThat(fileIO.properties()).isEqualTo(expectedConfig);
          fileIO.deletePrefix(prefix);
        }
        assertThat(gcsFiles.constructed()).hasSize(attempt + 1);
        GCSFileIO gcs = gcsFiles.constructed().get(attempt);
        verify(gcs)
            .initialize(
                argThat(config -> config.entrySet().containsAll(expectedConfig.entrySet())));
        verify(gcs).listPrefix(prefix);
        verify(batch, times(attempt + 1)).delete(expectedDelete);
        verify(batch, times(attempt + 1)).submit();
        verify(gcs, never()).deleteFiles(any());
        verify(gcs, never()).deleteFile(any(String.class));
        verify(gcs).close();
      }
    }
    verify(vendor, times(2))
        .vendCredential(path, CredentialContext.READ_WRITE, CredentialUse.cleanup(RESOURCE_ID));
  }

  @Test
  public void testGetCleanupFileIOForLocalPathDoesNotVendCredentials() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));

    try (SupportsPrefixOperations operations =
        fileOps.getCleanupFileIO(
            NormalizedURL.from(rootBase.toString()),
            RESOURCE_ID,
            CooperativeDeadline.NO_DEADLINE)) {
      assertThat(operations).isInstanceOf(SimpleLocalFileIO.class);
    }
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(
      strings = {
        "s3://bucket",
        "gs://bucket",
        "abfs://c@a.dfs.core.windows.net",
        "abfss://c@a.dfs.core.windows.net"
      })
  public void registeredCloudCleanupChecksBoundaryBeforeCredentials(String base) {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations operations =
        new FileOperationsImpl(vendor, new ServerProperties(new Properties()));
    NormalizedURL location = NormalizedURL.from(base + "/table");
    for (NormalizedURL boundary :
        new NormalizedURL[] {
          null,
          location,
          NormalizedURL.from(base + "/sibling"),
          NormalizedURL.from(base + "/table/child")
        }) {
      assertThatThrownBy(
              () ->
                  operations.getRegisteredCleanupFileIO(
                      location, boundary, RESOURCE_ID, CooperativeDeadline.NO_DEADLINE))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION));
    }
    org.mockito.Mockito.verifyNoInteractions(vendor);
  }

  @Test
  public void registeredLocalCleanupRequiresItsContainingBoundary() throws Exception {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    FileOperations operations =
        new FileOperationsImpl(vendor, new ServerProperties(new Properties()));
    Path boundary = Files.createDirectory(rootBase.resolve("boundary"));
    Path table = Files.createDirectories(boundary.resolve("adopted"));
    Path data = Files.writeString(table.resolve("data.txt"), "data");
    Path retained = Files.writeString(boundary.resolve("keep.txt"), "keep");
    NormalizedURL location = NormalizedURL.from(table.toUri());
    for (NormalizedURL invalid :
        new NormalizedURL[] {
          null,
          location,
          NormalizedURL.from(rootBase.resolve("sibling").toUri()),
          NormalizedURL.from(table.resolve("child").toUri())
        }) {
      assertThatThrownBy(
              () ->
                  operations.getRegisteredCleanupFileIO(
                      location, invalid, RESOURCE_ID, CooperativeDeadline.NO_DEADLINE))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION))
          .hasMessage("Registered cleanup requires its original storage boundary.");
    }
    try (SupportsPrefixOperations cleanup =
        operations.getRegisteredCleanupFileIO(
            location,
            NormalizedURL.from(boundary.toUri()),
            RESOURCE_ID,
            CooperativeDeadline.NO_DEADLINE)) {
      cleanup.deletePrefix(location + "/");
    }
    assertThat(data).doesNotExist();
    assertThat(retained).hasContent("keep");
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testGetCleanupFileIOForAdlsUsesFreshCredentials() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .azureUserDelegationSas(new AzureUserDelegationSAS().sasToken("first-token")),
            new TemporaryCredentials()
                .azureUserDelegationSas(new AzureUserDelegationSAS().sasToken("second-token")));
    FileOperations fileOps = new FileOperationsImpl(vendor, new ServerProperties(new Properties()));
    DataLakeFileSystemClient client = mock(DataLakeFileSystemClient.class);
    DataLakeDirectoryClient directory = mock(DataLakeDirectoryClient.class);
    PagedIterable<PathItem> listing = mock(PagedIterable.class);
    when(listing.iterator()).thenAnswer(ignored -> List.<PathItem>of().iterator());
    when(client.listPaths(any(), isNull())).thenReturn(listing);
    when(client.getDirectoryClient("tables/id")).thenReturn(directory);
    try (MockedConstruction<ADLSFileIO> adlsFiles =
        mockConstruction(
            ADLSFileIO.class,
            (adls, context) -> when(adls.client(anyString())).thenReturn(client))) {
      List<String> schemes = List.of("abfs", "abfss");
      List<String> tokens = List.of("first-token", "second-token");
      for (int attempt = 0; attempt < schemes.size(); attempt++) {
        NormalizedURL path =
            NormalizedURL.from(
                schemes.get(attempt) + "://container@account.dfs.core.windows.net/tables/id");
        try (SupportsPrefixOperations operations =
            fileOps.getCleanupFileIO(path, RESOURCE_ID, CooperativeDeadline.NO_DEADLINE)) {
          operations.deletePrefix(path + "/");
        }
        assertThat(adlsFiles.constructed()).hasSize(attempt + 1);
        ADLSFileIO adls = adlsFiles.constructed().get(attempt);
        verify(adls)
            .initialize(
                Map.of(
                    AzureProperties.ADLS_SAS_TOKEN_PREFIX + "account.dfs.core.windows.net",
                    tokens.get(attempt)));
        verify(adls).close();
        verify(vendor)
            .vendCredential(path, CredentialContext.READ_WRITE, CredentialUse.cleanup(RESOURCE_ID));
      }
    }
    verify(directory, times(2)).deleteIfExists();
  }

  /**
   * A vendor that returns static AWS credentials with no region (region comes from config only).
   */
  private static StorageCredentialVendor awsCredentialVendor() {
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("AKIA")
                        .secretAccessKey("secret")
                        .sessionToken("token")));
    return vendor;
  }

  /** FileOperations with no configured region, whose region-discovery client is {@code mockS3}. */
  private static FileOperations fileOpsWithDiscoveryClient(S3Client mockS3) {
    S3ClientBuilder builder = mock(S3ClientBuilder.class);
    when(builder.credentialsProvider(any())).thenReturn(builder);
    when(builder.region(any())).thenReturn(builder);
    when(builder.overrideConfiguration(any(Consumer.class))).thenReturn(builder);
    when(builder.build()).thenReturn(mockS3);
    return new FileOperationsImpl(
        awsCredentialVendor(), new ServerProperties(new Properties()), () -> builder);
  }

  private static S3Exception s3ExceptionWithBucketRegion(int statusCode, String region) {
    SdkHttpResponse.Builder http = SdkHttpResponse.builder();
    if (region != null) {
      http.putHeader("x-amz-bucket-region", region);
    }
    return (S3Exception)
        S3Exception.builder()
            .statusCode(statusCode)
            .awsErrorDetails(AwsErrorDetails.builder().sdkHttpResponse(http.build()).build())
            .build();
  }

  @Test
  public void testGetFileIOConfigS3DiscoversRegionWhenNotConfigured() {
    // Also for valid bucket names that are not valid host names, such as data.2024 or my_bucket.
    for (String bucket : List.of("my-bucket", "data.2024", "my_bucket")) {
      S3Client s3 = mock(S3Client.class);
      when(s3.headBucket(any(HeadBucketRequest.class)))
          .thenReturn(HeadBucketResponse.builder().bucketRegion("eu-central-1").build());
      FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

      Map<String, String> config =
          fileOps.getFileIOConfig(NormalizedURL.from("s3://" + bucket + "/table"));

      assertThat(config)
          .as(bucket)
          .containsEntry(AwsClientProperties.CLIENT_REGION, "eu-central-1");
      ArgumentCaptor<HeadBucketRequest> request = ArgumentCaptor.forClass(HeadBucketRequest.class);
      verify(s3).headBucket(request.capture());
      assertThat(request.getValue().bucket()).as(bucket).isEqualTo(bucket);
    }
  }

  @Test
  public void testGetFileIOConfigS3RefusesAnInvalidBucketWithoutDiscovery() {
    // Checked on the URL as written: the storage base would decode %62ucket into bucket.
    for (String location : List.of("s3://%62ucket/t", "s3://*/t", "s3://user@bucket/t")) {
      S3Client s3 = mock(S3Client.class);
      FileOperations fileOps = fileOpsWithDiscoveryClient(s3);
      NormalizedURL url = NormalizedURL.from(location);

      assertThatThrownBy(() -> fileOps.getFileIOConfig(url))
          .as(location)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
          .hasMessageContaining(url.toString());
      verify(s3, never()).headBucket(any(HeadBucketRequest.class));
    }
  }

  @Test
  public void testGetFileIOConfigS3CachesDiscoveredRegion() {
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenReturn(HeadBucketResponse.builder().bucketRegion("eu-central-1").build());
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);
    NormalizedURL path = NormalizedURL.from("s3://my-bucket/table");

    Map<String, String> first = fileOps.getFileIOConfig(path);
    Map<String, String> second = fileOps.getFileIOConfig(path);

    verify(s3, times(1)).headBucket(any(HeadBucketRequest.class));
    // Both calls return the discovered region; the second is served from the cache.
    assertThat(first).containsEntry(AwsClientProperties.CLIENT_REGION, "eu-central-1");
    assertThat(second).containsEntry(AwsClientProperties.CLIENT_REGION, "eu-central-1");
  }

  @Test
  public void testGetFileIOConfigS3ConfiguredRegionSkipsDiscovery() {
    Properties props = new Properties();
    props.setProperty("s3.bucketPath.0", "s3://my-bucket");
    props.setProperty("s3.region.0", "us-west-2");
    props.setProperty("s3.awsRoleArn.0", "arn:aws:iam::123456789012:role/test");
    @SuppressWarnings("unchecked")
    Supplier<S3ClientBuilder> supplier = mock(Supplier.class);
    FileOperations fileOps =
        new FileOperationsImpl(awsCredentialVendor(), new ServerProperties(props), supplier);

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("s3://my-bucket/table"));

    assertThat(config).containsEntry(AwsClientProperties.CLIENT_REGION, "us-west-2");
    // The bucket is checked as written, so an escape does not reach the configured region.
    NormalizedURL escaped = NormalizedURL.from("s3://%6Dy-bucket/table");
    assertThatThrownBy(() -> fileOps.getFileIOConfig(escaped))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    verify(supplier, never()).get();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGetFileIOConfigS3CompatibleEndpointSkipsDiscovery(boolean isPathStyleAccess) {
    // The bucket is not on AWS, so asking AWS for its region would be wrong.
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("key-id-1")
                        .secretAccessKey("key-value-1")
                        .sessionToken("session-1"))
                .externalLocationSettings(compatSettings(isPathStyleAccess)));
    @SuppressWarnings("unchecked")
    Supplier<S3ClientBuilder> supplier = mock(Supplier.class);
    FileOperations fileOps =
        new FileOperationsImpl(vendor, new ServerProperties(new Properties()), supplier);

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("s3://compat-bucket/table"));

    // The region and addressing style are vended along with the endpoint.
    assertThat(config)
        .containsEntry(S3FileIOProperties.ENDPOINT, "http://storage.example.com:9000")
        .containsEntry(S3FileIOProperties.PATH_STYLE_ACCESS, String.valueOf(isPathStyleAccess))
        .containsEntry(AwsClientProperties.CLIENT_REGION, "eu-test-1");
    verify(supplier, never()).get();
  }

  @Test
  public void testGetFileIOConfigStaticKeyHasNoRefreshEndpoint() {
    // A vended key pair has a lifetime but no session token. Iceberg's refreshing provider requires
    // a session token, so the client gets neither the lifetime nor the refresh endpoint and keeps
    // the key pair it was handed.
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials().accessKeyId("key-id-1").secretAccessKey("key-value-1"))
                .externalLocationSettings(compatSettings(/* isPathStyleAccess= */ true))
                .expirationTime(System.currentTimeMillis() + 3_600_000L));
    FileOperations fileOps =
        new FileOperationsImpl(
            vendor, new ServerProperties(new Properties()), mock(Supplier.class));

    Map<String, String> config =
        fileOps.getFileIOConfig(
            NormalizedURL.from("s3://compat-bucket/table"),
            CredentialContext.READ_ONLY,
            Optional.of("v1/catalogs/c/namespaces/n/tables/t/credentials"));

    assertThat(config)
        .containsEntry(S3FileIOProperties.ACCESS_KEY_ID, "key-id-1")
        .doesNotContainKeys(
            S3FileIOProperties.SESSION_TOKEN,
            S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS,
            AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT);
  }

  /** The settings of an external location on S3-compatible storage, as a vend carries them. */
  private static ExternalLocationSettings compatSettings(boolean isPathStyleAccess) {
    return new ExternalLocationSettings()
        .s3Compatible(
            new S3CompatibleSettings()
                .endpoint("http://storage.example.com:9000")
                .region("eu-test-1")
                .pathStyleAccess(isPathStyleAccess));
  }

  @Test
  public void testGetFileIOConfigS3EndpointOnlyCarriesNoKeys() {
    // A credential that does not vend keys returns only the location's settings (endpoint,
    // region, path style); the client uses its own keys.
    StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
    when(vendor.vendCredential(any(), any(), any()))
        .thenReturn(
            new TemporaryCredentials()
                .externalLocationSettings(compatSettings(/* isPathStyleAccess= */ true)));
    FileOperations fileOps =
        new FileOperationsImpl(
            vendor, new ServerProperties(new Properties()), mock(Supplier.class));

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("s3://compat-bucket/table"));

    assertThat(config)
        .containsEntry(S3FileIOProperties.ENDPOINT, "http://storage.example.com:9000")
        .doesNotContainKeys(
            S3FileIOProperties.ACCESS_KEY_ID,
            S3FileIOProperties.SECRET_ACCESS_KEY,
            S3FileIOProperties.SESSION_TOKEN);
  }

  @Test
  public void testGetFileIOConfigS3ResolvesRegionFromExceptionHeader() {
    // A cross-region (301) or access-denied (403) HeadBucket still carries x-amz-bucket-region.
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenThrow(s3ExceptionWithBucketRegion(301, "ap-south-1"));
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

    Map<String, String> config =
        fileOps.getFileIOConfig(NormalizedURL.from("s3://cross-region-bucket/table"));

    assertThat(config).containsEntry(AwsClientProperties.CLIENT_REGION, "ap-south-1");
  }

  @Test
  public void testGetFileIOConfigS3UndeterminableRegionThrowsFailedPrecondition() {
    // A definitive 4xx with no region header: the region cannot be determined, so fail permanently.
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenThrow(s3ExceptionWithBucketRegion(404, null));
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

    assertThatThrownBy(
            () -> fileOps.getFileIOConfig(NormalizedURL.from("s3://missing-bucket/table")))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION))
        .hasMessageContaining("missing-bucket");
  }

  @Test
  public void testGetFileIOConfigS3TransientDiscoveryFailureIsRetriableAndNotCached() {
    // A network/SDK failure leaves the region undetermined: retriable (not a permanent 400), and
    // the failure is not cached, so a later call re-attempts discovery.
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenThrow(SdkClientException.create("connection reset"))
        .thenReturn(HeadBucketResponse.builder().bucketRegion("us-east-2").build());
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);
    NormalizedURL path = NormalizedURL.from("s3://flaky-bucket/table");

    assertThatThrownBy(() -> fileOps.getFileIOConfig(path))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INTERNAL));

    assertThat(fileOps.getFileIOConfig(path))
        .containsEntry(AwsClientProperties.CLIENT_REGION, "us-east-2");
    verify(s3, times(2)).headBucket(any(HeadBucketRequest.class));
  }

  @Test
  public void testGetFileIOConfigS3ServiceErrorWithoutRegionIsRetriable() {
    // A 5xx (or throttling) HeadBucket with no region header is transient, not a permanent 400.
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenThrow(s3ExceptionWithBucketRegion(503, null));
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

    assertThatThrownBy(() -> fileOps.getFileIOConfig(NormalizedURL.from("s3://throttled/table")))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INTERNAL));
  }

  @Test
  public void testGetFileIOConfigS3SuccessWithoutRegionThrowsFailedPrecondition() {
    // A 200 HeadBucket that carries no region cannot be resolved; fail rather than cache null.
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenReturn(HeadBucketResponse.builder().build());
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

    assertThatThrownBy(() -> fileOps.getFileIOConfig(NormalizedURL.from("s3://no-region/table")))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION));
  }

  @Test
  public void testGetFileIOConfigS3ThrottlingWithoutRegionIsRetriable() {
    // A throttling HeadBucket with a sub-500 status is transient via isThrottlingException(),
    // independent of the status-code check (which the 503 case already covers).
    S3Client s3 = mock(S3Client.class);
    S3Exception throttled = mock(S3Exception.class);
    when(throttled.statusCode()).thenReturn(400);
    when(throttled.isThrottlingException()).thenReturn(true);
    when(s3.headBucket(any(HeadBucketRequest.class))).thenThrow(throttled);
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

    assertThatThrownBy(() -> fileOps.getFileIOConfig(NormalizedURL.from("s3://throttled/table")))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INTERNAL));
  }

  @Test
  public void testGetFileIOConfigS3RequestTimeoutIsRetriable() {
    // A 408 Request Timeout with no region header is transient, not a permanent misconfiguration.
    S3Client s3 = mock(S3Client.class);
    when(s3.headBucket(any(HeadBucketRequest.class)))
        .thenThrow(s3ExceptionWithBucketRegion(408, null));
    FileOperations fileOps = fileOpsWithDiscoveryClient(s3);

    assertThatThrownBy(() -> fileOps.getFileIOConfig(NormalizedURL.from("s3://timeout-408/table")))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INTERNAL));
  }
}
