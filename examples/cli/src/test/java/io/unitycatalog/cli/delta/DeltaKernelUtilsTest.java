package io.unitycatalog.cli.delta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.model.AwsCredentials;
import io.unitycatalog.client.model.ExternalLocationSettings;
import io.unitycatalog.client.model.S3CompatibleSettings;
import io.unitycatalog.client.model.TemporaryCredentials;
import java.net.URI;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

public class DeltaKernelUtilsTest {
  private static final String COMPAT_TABLE = "s3://bucket/t";

  @Test
  public void testS3CompatibleConfigurationUsesTheVendedEndpoint() {
    String endpoint = "http://storage.example.com:9000";
    Configuration withKeys =
        DeltaKernelUtils.getHDFSConfiguration(
            URI.create(COMPAT_TABLE),
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials().accessKeyId("key-id-1").secretAccessKey("key-value-1"))
                .externalLocationSettings(settings(endpoint, "eu-test-1", true)));
    // At the table's bucket scope, which a bucket option in core-site.xml cannot override.
    assertThat(withKeys.get("fs.s3a.bucket.bucket.endpoint")).isEqualTo(endpoint);
    // Hadoop's file system cache, keyed by bucket and user, would ignore the endpoint and keys.
    assertThat(withKeys.get("fs.s3a.impl.disable.cache")).isEqualTo("true");
    assertThat(withKeys.get("fs.s3.impl.disable.cache")).isEqualTo("true");
    assertThat(withKeys.get("fs.s3a.bucket.bucket.endpoint.region")).isEqualTo("eu-test-1");
    assertThat(withKeys.get("fs.s3a.bucket.bucket.path.style.access")).isEqualTo("true");
    // Virtual-hosted when the location says so, or does not say.
    for (Boolean pathStyleAccess : Arrays.asList(false, null)) {
      assertThat(
              DeltaKernelUtils.getHDFSConfiguration(
                      URI.create(COMPAT_TABLE),
                      new TemporaryCredentials()
                          .externalLocationSettings(settings(endpoint, null, pathStyleAccess)))
                  .get("fs.s3a.bucket.bucket.path.style.access"))
          .isEqualTo("false");
    }
    assertThat(withKeys.get("fs.s3a.bucket.bucket.session.token")).isEmpty();
    assertThat(withKeys.get("fs.s3a.bucket.bucket.access.key")).isEqualTo("key-id-1");
    assertThat(withKeys.get("fs.s3a.bucket.bucket.aws.credentials.provider"))
        .isEqualTo("org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
    // Only at the bucket's scope, so that a file in another bucket does not get the keys.
    assertThat(withKeys.get("fs.s3a.access.key")).isNull();
    assertThat(withKeys.get("fs.s3a.secret.key")).isNull();

    // A credential that does not vend keys sends only the location's settings.
    Configuration endpointOnly =
        DeltaKernelUtils.getHDFSConfiguration(
            URI.create(COMPAT_TABLE),
            new TemporaryCredentials().externalLocationSettings(settings(endpoint, null, true)));
    assertThat(endpointOnly.get("fs.s3a.bucket.bucket.endpoint")).isEqualTo(endpoint);
    assertThat(endpointOnly.get("fs.s3a.bucket.bucket.session.token")).isNull();
    assertThat(endpointOnly.get("fs.s3a.bucket.bucket.access.key")).isNull();
    assertThat(endpointOnly.get("fs.s3a.access.key")).isNull();
  }

  @Test
  public void testAwsConfigurationIsUnchanged() {
    Configuration aws =
        DeltaKernelUtils.getHDFSConfiguration(
            URI.create(COMPAT_TABLE),
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("key-id-1")
                        .secretAccessKey("key-value-1")
                        .sessionToken("session-1")));
    assertThat(aws.get("fs.s3a.session.token")).isEqualTo("session-1");
    assertThat(aws.get("fs.s3a.bucket.bucket.endpoint")).isNull();
    assertThat(aws.get("fs.s3a.bucket.bucket.endpoint.region")).isNull();
  }

  private static ExternalLocationSettings settings(
      String endpoint, String region, Boolean pathStyleAccess) {
    return new ExternalLocationSettings()
        .s3Compatible(
            new S3CompatibleSettings()
                .endpoint(endpoint)
                .region(region)
                .pathStyleAccess(pathStyleAccess));
  }

  private record Malformed(TemporaryCredentials credentials, String error) {}

  @Test
  public void testMalformedCredentialsAreRejected() {
    // Only a response with just the location's settings leaves the keys to the environment.
    ExternalLocationSettings compat = settings("http://storage.example.com", null, true);
    List<Malformed> cases =
        List.of(
            new Malformed(new TemporaryCredentials(), "AWS temporary credentials are missing"),
            new Malformed(
                new TemporaryCredentials().awsTempCredentials(new AwsCredentials()),
                "AWS access key is missing"),
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().secretAccessKey("v")),
                "AWS access key is missing"),
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().sessionToken("t"))
                    .externalLocationSettings(compat),
                "AWS access key is missing"),
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().accessKeyId("k")),
                "AWS secret key is missing"),
            // AWS S3 always vends a session token.
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().accessKeyId("k").secretAccessKey("v")),
                "AWS session token is missing"),
            // S3-compatible storage may vend none, but one that is set must not be empty.
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(
                        new AwsCredentials().accessKeyId("k").secretAccessKey("v").sessionToken(""))
                    .externalLocationSettings(compat),
                "AWS session token is missing"));
    for (Malformed c : cases) {
      assertThatThrownBy(
              () ->
                  DeltaKernelUtils.getHDFSConfiguration(URI.create(COMPAT_TABLE), c.credentials()))
          .as(c.toString())
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(c.error());
    }
  }
}
