package io.unitycatalog.server.service.credential.aws;

import static io.unitycatalog.server.service.credential.CredentialContext.Privilege.SELECT;
import static io.unitycatalog.server.service.credential.CredentialContext.Privilege.UPDATE;
import static io.unitycatalog.server.service.credential.aws.AwsPolicyGenerator.AWS_PARTITION;
import static io.unitycatalog.server.service.credential.aws.AwsPolicyGenerator.BUCKET_STATEMENT;
import static io.unitycatalog.server.service.credential.aws.AwsPolicyGenerator.KMS_STATEMENT;
import static io.unitycatalog.server.service.credential.aws.AwsPolicyGenerator.OPERATION_STATEMENT;
import static io.unitycatalog.server.service.credential.aws.AwsPolicyGenerator.POLICY_STATEMENT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.PureResourceNames;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import software.amazon.awssdk.regions.Region;

public class AwsPolicyGeneratorTest {

  private static final ObjectMapper JSON_MAPPER = new ObjectMapper();
  private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

  @Test
  public void testVolumePolicyCoversKeyReadByCli() throws Exception {
    java.net.URI root = java.net.URI.create("s3://bucket/sales%20data/");
    org.apache.hadoop.fs.Path path =
        new org.apache.hadoop.fs.Path(
            java.net.URI.create(root.resolve("record.json").toString().replace("s3:", "s3a:")));
    assertThat(path.toUri().getPath()).isEqualTo("/sales data/record.json");
    String policy =
        AwsPolicyGenerator.generatePolicy(Set.of(SELECT), List.of(NormalizedURL.from(root)));
    JsonNode resources = JSON_MAPPER.readTree(policy).get("Statement").get(0).get("Resource");
    assertThat(resources).map(JsonNode::asText).contains("arn:aws:s3:::bucket/sales data/*");
  }

  @Test
  public void testPoliciesTemplatesYaml() {
    assertThatNoException().isThrownBy(() -> YAML_MAPPER.readTree(POLICY_STATEMENT));

    assertThatNoException().isThrownBy(() -> YAML_MAPPER.readTree(BUCKET_STATEMENT));

    assertThatNoException().isThrownBy(() -> YAML_MAPPER.readTree(OPERATION_STATEMENT));

    assertThatNoException().isThrownBy(() -> YAML_MAPPER.readTree(KMS_STATEMENT));
  }

  @SneakyThrows
  @Test
  public void testPolicySubstitution() {
    String bucket = "test-bucket";
    String prefix = "%s/%s".formatted(UUID.randomUUID(), UUID.randomUUID());
    NormalizedURL location = NormalizedURL.from("s3://%s/%s".formatted(bucket, prefix));

    String policy = AwsPolicyGenerator.generatePolicy(Set.of(SELECT), List.of(location));

    JsonNode node = JSON_MAPPER.readTree(policy);
    assertThat(node.get("Statement").get(1).get("Resource").get(0).asText())
        .isEqualTo("arn:aws:s3:::" + bucket);

    node.findPath("s3:prefix").forEach(e -> assertThat(e.asText()).startsWith(prefix));
  }

  @Test
  public void testWildcardPathDoesNotProduceBucketWidePolicy() throws Exception {
    String bucket = "victim-bucket";
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE), List.of(NormalizedURL.from("s3://%s/*".formatted(bucket))));

    JsonNode node = JSON_MAPPER.readTree(policy);
    assertThat(node.get("Statement").get(0).get("Resource"))
        .map(JsonNode::asText)
        .containsExactly(
            "arn:aws:s3:::%s/${*}/*".formatted(bucket), "arn:aws:s3:::%s/${*}".formatted(bucket))
        .doesNotContain(
            "arn:aws:s3:::%s/*/*".formatted(bucket), "arn:aws:s3:::%s/*".formatted(bucket));
    assertThat(node.get("Statement").get(1).findPath("s3:prefix"))
        .map(JsonNode::asText)
        .containsExactly("${*}", "${*}/", "${*}/*")
        .doesNotContain("*", "*/", "*/*");
  }

  @Test
  public void testEncodedTrailingSlashAllowsListingUnderKey() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT), List.of(NormalizedURL.from("s3://bucket/external/%61%2F")));

    // Listing with the prefix external/a/ returns every key under it, although the credential reads
    // only external/a/ itself and the keys under external/a//. ExternalLocationUtils relies on this
    // when it compares the key with managed storage.
    JsonNode node = JSON_MAPPER.readTree(policy);
    assertThat(node.get("Statement").get(1).findPath("s3:prefix"))
        .map(JsonNode::asText)
        .containsExactly("external/a/", "external/a//", "external/a//*");
    assertThat(node.get("Statement").get(0).get("Resource"))
        .map(JsonNode::asText)
        .containsExactly("arn:aws:s3:::bucket/external/a//*", "arn:aws:s3:::bucket/external/a/");
  }

  @ParameterizedTest(name = "{index}: {0} becomes {1}")
  @CsvSource({
    "%2A, ${*}",
    "%2a, ${*}",
    "%3F, ${?}",
    "%3f, ${?}",
    "prefix*middle, prefix${*}middle",
    "prefix%3Fmiddle, prefix${?}middle",
    "%24%7Baws:username%7D, ${$}{aws:username}",
    "$%7B*%7D, ${$}{${*}}"
  })
  public void testPolicyEscapesIamSpecialCharacters(String encodedPath, String expectedPath)
      throws Exception {
    String bucket = "victim-bucket";
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE),
            List.of(NormalizedURL.from("s3://%s/%s".formatted(bucket, encodedPath))));

    JsonNode node = JSON_MAPPER.readTree(policy);
    assertThat(node.get("Statement").get(0).get("Resource"))
        .map(JsonNode::asText)
        .containsExactly(
            "arn:aws:s3:::%s/%s/*".formatted(bucket, expectedPath),
            "arn:aws:s3:::%s/%s".formatted(bucket, expectedPath));
    assertThat(node.get("Statement").get(1).findPath("s3:prefix"))
        .map(JsonNode::asText)
        .containsExactly(expectedPath, expectedPath + "/", expectedPath + "/*");
  }

  @Test
  public void testS3CompatiblePolicyUsesAwsPartitionAndOmitsKms() throws Exception {
    // A non-AWS role ARN format must not leak into the S3 resource ARNs these stores expect.
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE),
            List.of(NormalizedURL.from("s3://compat-bucket/data")),
            "arn:minio:iam:::role/uc-role",
            Region.US_EAST_1,
            /* isS3Compatible= */ true);

    List<String> resources = new ArrayList<>();
    JSON_MAPPER
        .readTree(policy)
        .get("Statement")
        .forEach(statement -> statement.path("Resource").forEach(r -> resources.add(r.asText())));
    assertThat(resources)
        .containsExactly(
            "arn:aws:s3:::compat-bucket/data/*",
            "arn:aws:s3:::compat-bucket/data",
            "arn:aws:s3:::compat-bucket");
    assertThat(policy).doesNotContain("kms:");
  }

  @Test
  public void testS3CompatiblePrnRoleUsesPrnResourcesAndOmitsKms() throws Exception {
    String rolePrn = "prn::iam:array-id/local:obj-account-id/42:role/vend";
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE),
            List.of(
                NormalizedURL.from("s3://blogsts-lake/wh/ns1/t1"),
                NormalizedURL.from("s3://root-bucket")),
            rolePrn,
            Region.US_EAST_1,
            /* isS3Compatible= */ true);

    List<String> resources = new ArrayList<>();
    JSON_MAPPER
        .readTree(policy)
        .get("Statement")
        .forEach(statement -> statement.path("Resource").forEach(r -> resources.add(r.asText())));
    assertThat(resources)
        .containsExactlyInAnyOrder(
            "prn::s3:array-id/local:obj-account-id/42:blogsts-lake/wh/ns1/t1/*",
            "prn::s3:array-id/local:obj-account-id/42:blogsts-lake/wh/ns1/t1",
            "prn::s3:array-id/local:obj-account-id/42:blogsts-lake",
            "prn::s3:array-id/local:obj-account-id/42:root-bucket/*",
            "prn::s3:array-id/local:obj-account-id/42:root-bucket");
    assertThat(policy).doesNotContain("arn:").doesNotContain("kms:");
  }

  @Test
  public void testPrnRoleDoesNotAffectAwsStsPolicy() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT),
            List.of(NormalizedURL.from("s3://aws-bucket/data")),
            "prn::iam:array-id/local:obj-account-id/42:role/vend",
            Region.US_EAST_1,
            /* isS3Compatible= */ false);

    assertThat(policy)
        .contains("arn:aws:s3:::aws-bucket/data/*")
        .contains("arn:aws:s3:::aws-bucket")
        .doesNotContain("prn:");
    assertThat(findKmsStatement(JSON_MAPPER.readTree(policy))).isNotNull();
  }

  @Test
  public void testPrnS3ResourcePrefix() {
    assertThat(
            PureResourceNames.s3ResourcePrefix(
                "prn::iam:array-id/local:obj-account-id/42:role/vend"))
        .contains("prn::s3:array-id/local:obj-account-id/42:");
    assertThat(
            PureResourceNames.s3ResourcePrefix(
                "prn::iam:array-id/local:obj-account-id/42:role/path:with:colons"))
        .contains("prn::s3:array-id/local:obj-account-id/42:");
    assertThat(
            PureResourceNames.s3ResourcePrefix(
                "prn:part:iam:array-id/local:obj-account-id/42:role/vend"))
        .contains("prn:part:s3:array-id/local:obj-account-id/42:");
    assertThat(PureResourceNames.s3ResourcePrefix("prn::iam:array-id/local::role/vend"))
        .contains("prn::s3:array-id/local::");

    for (String invalid :
        List.of(
            "",
            "arn:aws:iam::123456789012:role/r",
            "prn:",
            "prn:not-a-prn",
            "prn::iam:array-id/local:role/vend",
            "prn:::array-id/local:obj-account-id/42:role/vend",
            "prn::iam:array-id/local:obj-account-id/42:",
            "prn::iam:*:*:role/vend",
            "prn:*:iam:array-id/local:obj-account-id/42:role/vend",
            "prn::iam:array-id/?:obj-account-id/42:role/vend",
            "prn::iam:array-id/local:${aws:username}:role/vend")) {
      assertThat(PureResourceNames.s3ResourcePrefix(invalid)).as(invalid).isEmpty();
    }
    assertThat(PureResourceNames.s3ResourcePrefix(null)).isEmpty();
  }

  @Test
  public void testPolicyLeavesOrdinaryPathUnchanged() throws Exception {
    // Valid bucket names that are not valid host names, such as data.2024 or my_bucket, too.
    for (String bucket : List.of("my-bucket", "data.2024", "my_bucket")) {
      String policy =
          AwsPolicyGenerator.generatePolicy(
              Set.of(SELECT), List.of(NormalizedURL.from("s3://" + bucket + "/path1/table1")));

      JsonNode node = JSON_MAPPER.readTree(policy);
      assertThat(node.get("Statement").get(0).get("Resource"))
          .as(bucket)
          .map(JsonNode::asText)
          .containsExactly(
              "arn:aws:s3:::" + bucket + "/path1/table1/*",
              "arn:aws:s3:::" + bucket + "/path1/table1");
      assertThat(node.get("Statement").get(1).get("Resource"))
          .as(bucket)
          .map(JsonNode::asText)
          .containsExactly("arn:aws:s3:::" + bucket);
      assertThat(node.get("Statement").get(1).findPath("s3:prefix"))
          .as(bucket)
          .map(JsonNode::asText)
          .containsExactly("path1/table1", "path1/table1/", "path1/table1/*");
    }
    // An authority that is no bucket name, such as a wildcard that would name every bucket, an
    // escape, user info or a port, is refused rather than written into the policy's ARNs.
    for (String location :
        List.of(
            "s3://*/p",
            "s3://prod-*/p",
            "s3://%2A/p",
            "s3://%62ucket/p",
            "s3://user@bucket/p",
            "s3://bucket:80/p")) {
      // Built outside the assertion, so only generating the policy can throw; next to a valid
      // location, which does not hide the invalid one.
      NormalizedURL valid = NormalizedURL.from("s3://valid/p");
      NormalizedURL invalid = NormalizedURL.from(location);
      assertThatThrownBy(
              () -> AwsPolicyGenerator.generatePolicy(Set.of(SELECT), List.of(valid, invalid)))
          .as(location)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
          .hasMessageContaining(invalid.toString());
    }
  }

  @Test
  public void testPolicyPreservesIntentionalBucketRootWildcard() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT), List.of(NormalizedURL.from("s3://my-bucket")));

    JsonNode node = JSON_MAPPER.readTree(policy);
    assertThat(node.get("Statement").get(0).get("Resource"))
        .map(JsonNode::asText)
        .containsExactly("arn:aws:s3:::my-bucket/*");
    assertThat(node.get("Statement").get(1).findPath("s3:prefix"))
        .map(JsonNode::asText)
        .containsExactly("*");
  }

  @Test
  public void testPolicyWithStorageProfileLocations() {
    String updatePolicy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT, UPDATE),
            Stream.of(
                    "s3://my-bucket1/path1/table1", "s3://profile-bucket2/", "s3://profile-bucket3")
                .map(NormalizedURL::from)
                .toList());

    assertThat(updatePolicy)
        .contains("s3:PutObject")
        .contains("s3:GetObject")
        .contains("s3:DeleteObject")
        .contains("s3:AbortMultipartUpload")
        .contains("s3:ListMultipartUploadParts")
        .doesNotContain("s3:PutO*")
        .doesNotContain("s3:GetO*")
        .doesNotContain("s3:DeleteO*")
        .doesNotContain("s3:*Multipart*")
        .contains("arn:aws:s3:::profile-bucket2/*")
        .contains("arn:aws:s3:::profile-bucket3/*");

    String selectPolicy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT),
            Stream.of(
                    "s3://my-bucket1/path1/table1",
                    "s3://my-bucket2/path2/table2",
                    "s3://my-bucket1/path3/table3")
                .map(NormalizedURL::from)
                .toList());

    assertThat(selectPolicy)
        .doesNotContain("s3:PutObject")
        .doesNotContain("s3:DeleteObject")
        .doesNotContain("s3:PutO*")
        .doesNotContain("s3:DeleteO*")
        .contains("s3:GetObject")
        .doesNotContain("s3:GetO*");
  }

  @Test
  public void testSelectPolicyGrantsKmsDecrypt() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT), List.of(NormalizedURL.from("s3://my-bucket/path1/table1")));

    JsonNode statement = findKmsStatement(JSON_MAPPER.readTree(policy));
    assertThat(statement).isNotNull();
    assertThat(statement.path("Action")).map(JsonNode::asText).containsExactly("kms:Decrypt");
    assertThat(statement.path("Resource")).map(JsonNode::asText).containsExactly("*");
    assertThat(statement.findPath("kms:ViaService").asText()).isEqualTo("s3.*.amazonaws.com");
  }

  @Test
  public void testUpdatePolicyGrantsKmsDecryptAndGenerateDataKey() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE), List.of(NormalizedURL.from("s3://my-bucket/path1/table1")));

    JsonNode statement = findKmsStatement(JSON_MAPPER.readTree(policy));
    assertThat(statement).isNotNull();
    assertThat(statement.path("Action"))
        .map(JsonNode::asText)
        .containsExactlyInAnyOrder("kms:Decrypt", "kms:GenerateDataKey*");
    assertThat(statement.path("Resource")).map(JsonNode::asText).containsExactly("*");
    assertThat(statement.findPath("kms:ViaService").asText()).isEqualTo("s3.*.amazonaws.com");
  }

  @Test
  public void testKmsStatementOmitsEncryptionContext() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE), List.of(NormalizedURL.from("s3://my-bucket/path1/table1")));

    JsonNode statement = findKmsStatement(JSON_MAPPER.readTree(policy));
    assertThat(statement.findPath("kms:ViaService").asText()).isEqualTo("s3.*.amazonaws.com");
    assertThat(policy).doesNotContain("kms:EncryptionContext");
  }

  @Test
  public void testLongManagedTablePathFitsStsSessionPolicyLimit() {
    String location =
        "s3://example-managed-bucket/"
            + "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_catalog/"
            + "__unitystorage/schemas/11111111-2222-3333-4444-555555555555/"
            + "tables/66666666-7777-8888-9999-000000000000";
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE),
            List.of(NormalizedURL.from(location)),
            "arn:aws-us-gov:iam::123456789012:role/gov-role",
            Region.of("us-gov-west-1"));

    // STS rejects AssumeRole when the packed session policy hits 100%. The plaintext limit is
    // 2048 characters; staying well under that keeps packed size in budget on long paths.
    // GovCloud ARNs are used here because they are longer; commercial paths of the same length
    // can overflow too when encryption-context ARNs duplicate every S3 resource.
    assertThat(policy.length()).isLessThan(1600);
    assertThat(policy).doesNotContain("kms:EncryptionContext");
    assertThat(policy).contains("arn:aws-us-gov:s3:::example-managed-bucket");
  }

  @Test
  public void testKmsStatementDoesNotShiftS3Statements() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT), List.of(NormalizedURL.from("s3://my-bucket/path1/table1")));

    JsonNode statements = JSON_MAPPER.readTree(policy).get("Statement");
    assertThat(statements.get(0).path("Action"))
        .map(JsonNode::asText)
        .containsExactly("s3:GetObject");
    assertThat(statements.get(1).path("Action"))
        .map(JsonNode::asText)
        .containsExactly("s3:ListBucket");
  }

  @Test
  public void testUpdatePolicyEmitsExactMultipartActions() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE), List.of(NormalizedURL.from("s3://my-bucket/path1/table1")));

    JsonNode actions = JSON_MAPPER.readTree(policy).get("Statement").get(0).path("Action");
    assertThat(actions)
        .map(JsonNode::asText)
        .containsExactlyInAnyOrder(
            "s3:GetObject",
            "s3:PutObject",
            "s3:DeleteObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts");
  }

  @ParameterizedTest(name = "{index}: region {0} -> partition {1}")
  @CsvSource({
    "us-east-1, aws",
    "us-west-2, aws",
    "us-gov-west-1, aws-us-gov",
    "us-gov-east-1, aws-us-gov",
    "cn-north-1, aws-cn",
    "cn-northwest-1, aws-cn",
    "'', aws"
  })
  public void testPartitionFromRegion(String region, String expectedPartition) {
    assertThat(AwsPolicyGenerator.partitionFromRegion(regionOrNull(region)).id())
        .isEqualTo(expectedPartition);
  }

  @Test
  public void testNullRegionDefaultsToAwsPartition() {
    assertThat(AwsPolicyGenerator.partitionFromRegion(null).id()).isEqualTo(AWS_PARTITION);
  }

  @ParameterizedTest(name = "{index}: {0} -> {1}")
  @CsvSource({
    "arn:aws:iam::123456789012:role/r, aws",
    "arn:aws-us-gov:iam::123456789012:role/r, aws-us-gov",
    "arn:aws-cn:iam::123456789012:role/r, aws-cn"
  })
  public void testPartitionFromArn(String roleArn, String expectedPartition) {
    assertThat(AwsPolicyGenerator.partitionFromArn(roleArn).id()).isEqualTo(expectedPartition);
  }

  @Test
  public void testMissingOrMalformedRoleArnHasNoPartition() {
    assertThat(AwsPolicyGenerator.partitionFromArn(null)).isNull();
    assertThat(AwsPolicyGenerator.partitionFromArn("")).isNull();
    assertThat(AwsPolicyGenerator.partitionFromArn("not-an-arn")).isNull();
    assertThat(AwsPolicyGenerator.partitionFromArn("arn:")).isNull();
  }

  @Test
  public void testRoleArnPartitionWinsOverMismatchedRegion() {
    assertThat(
            AwsPolicyGenerator.iamPartition(
                    "arn:aws-us-gov:iam::123456789012:role/gov-role", Region.US_EAST_1)
                .id())
        .isEqualTo("aws-us-gov");
  }

  @Test
  public void testRegionPartitionUsedWhenRoleArnMissing() {
    assertThat(AwsPolicyGenerator.iamPartition(null, Region.of("us-gov-west-1")).id())
        .isEqualTo("aws-us-gov");
    assertThat(AwsPolicyGenerator.iamPartition("not-an-arn", Region.of("cn-north-1")).id())
        .isEqualTo("aws-cn");
  }

  @Test
  public void testBlankRoleAndRegionDefaultToAwsPartition() {
    assertThat(AwsPolicyGenerator.iamPartition(null, null).id()).isEqualTo(AWS_PARTITION);
    assertThat(AwsPolicyGenerator.iamPartition("", null).id()).isEqualTo(AWS_PARTITION);
  }

  @ParameterizedTest(name = "{index}: {0} uses {1}")
  @CsvSource({
    "us-east-1, arn:aws:s3:::my-bucket, s3.*.amazonaws.com",
    "us-gov-west-1, arn:aws-us-gov:s3:::my-bucket, s3.*.amazonaws.com",
    "cn-north-1, arn:aws-cn:s3:::my-bucket, s3.*.amazonaws.com.cn",
    "'', arn:aws:s3:::my-bucket, s3.*.amazonaws.com"
  })
  public void testSessionPolicyUsesRegionPartition(
      String region, String expectedBucketArn, String expectedViaService) throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT),
            List.of(NormalizedURL.from("s3://my-bucket/path1/table1")),
            null,
            regionOrNull(region));

    JsonNode root = JSON_MAPPER.readTree(policy);
    assertThat(root.get("Statement").get(0).get("Resource"))
        .map(JsonNode::asText)
        .containsExactly(
            expectedBucketArn + "/path1/table1/*", expectedBucketArn + "/path1/table1");
    assertThat(root.get("Statement").get(1).get("Resource").get(0).asText())
        .isEqualTo(expectedBucketArn);
    JsonNode kmsStatement = findKmsStatement(root);
    assertThat(kmsStatement.findPath("kms:ViaService").asText()).isEqualTo(expectedViaService);
    assertThat(policy).doesNotContain("kms:EncryptionContext");
  }

  @Test
  public void testGovCloudRoleArnDrivesPartitionWithoutRegion() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(UPDATE),
            List.of(NormalizedURL.from("s3://gov-bucket/path/table")),
            "arn:aws-us-gov:iam::123456789012:role/gov-role",
            null);

    assertThat(policy)
        .contains("arn:aws-us-gov:s3:::gov-bucket")
        .doesNotContain("arn:aws:s3:::gov-bucket");
    JsonNode statement = findKmsStatement(JSON_MAPPER.readTree(policy));
    assertThat(statement.findPath("kms:ViaService").asText()).isEqualTo("s3.*.amazonaws.com");
  }

  @Test
  public void testChinaPolicyUsesCnDnsSuffixForKmsViaService() throws Exception {
    String policy =
        AwsPolicyGenerator.generatePolicy(
            Set.of(SELECT),
            List.of(NormalizedURL.from("s3://cn-bucket/path/table")),
            "arn:aws-cn:iam::123456789012:role/cn-role",
            Region.US_EAST_1);

    assertThat(policy)
        .contains("arn:aws-cn:s3:::cn-bucket")
        .doesNotContain("arn:aws:s3:::cn-bucket");
    JsonNode statement = findKmsStatement(JSON_MAPPER.readTree(policy));
    assertThat(statement.findPath("kms:ViaService").asText()).isEqualTo("s3.*.amazonaws.com.cn");
  }

  private static Region regionOrNull(String regionId) {
    return regionId == null || regionId.isBlank() ? null : Region.of(regionId);
  }

  /**
   * Returns the statement that carries the KMS actions, or {@code null} when the policy has none.
   * Located by action prefix rather than by index so that the S3 statements the other tests assert
   * on by index stay where they are.
   */
  private static JsonNode findKmsStatement(JsonNode policyRoot) {
    for (JsonNode statement : policyRoot.path("Statement")) {
      for (JsonNode action : statement.path("Action")) {
        if (action.asText().startsWith("kms:")) {
          return statement;
        }
      }
    }
    return null;
  }
}
