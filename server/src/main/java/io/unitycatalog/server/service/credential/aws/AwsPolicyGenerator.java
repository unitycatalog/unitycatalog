package io.unitycatalog.server.service.credential.aws;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import software.amazon.awssdk.arns.Arn;
import software.amazon.awssdk.regions.PartitionMetadata;
import software.amazon.awssdk.regions.Region;

public class AwsPolicyGenerator {

  static final String AWS_PARTITION = "aws";

  /**
   * AWS STS limit on the plaintext of a session policy.
   *
   * @see <a href="https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html">
   *     AssumeRole</a>
   */
  static final int MAX_SESSION_POLICY_LENGTH = 2048;

  // Exact action names: some S3-compatible STS implementations reject partial
  // wildcards such as s3:GetO*. On AWS, multipart initiate/upload/complete are
  // authorized by s3:PutObject; abort and list-parts are separate actions.
  static final List<String> SELECT_ACTIONS = List.of("s3:GetObject");
  static final List<String> UPDATE_ACTIONS =
      List.of(
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts");

  // Reading an object encrypted with SSE-KMS requires kms:Decrypt, and writing one additionally
  // requires kms:GenerateDataKey*. Without these the vended session credentials can't touch a
  // table stored in a bucket with SSE-KMS, even when the assumed role itself is allowed to.
  static final List<String> SELECT_KMS_ACTIONS = List.of("kms:Decrypt");
  static final List<String> UPDATE_KMS_ACTIONS = List.of("kms:Decrypt", "kms:GenerateDataKey*");

  static final String POLICY_STATEMENT =
      """
      Version: 2012-10-17
      Statement: []
      """;

  static final String BUCKET_STATEMENT =
      """
      Effect: Allow
      Action:
        - s3:ListBucket
      Resource: []
      Condition:
        StringLike:
          "s3:prefix": []
      """;

  static final String OPERATION_STATEMENT =
      """
      Effect: Allow
      Action: []
      Resource: []
      """;

  // Unity Catalog doesn't know which KMS key a bucket is configured with, so the resource stays
  // open and the statement is narrowed to KMS calls made through S3. A session policy can only
  // narrow what the assumed role is already allowed to do, so a role without KMS access still
  // gets none. Encryption-context ARNs are omitted on purpose: they duplicate every S3 resource
  // in this policy, and on long managed-table paths that blows the STS packed-policy limit
  // ("Packed policy consumes 100% of allotted space"). S3 resource statements already constrain
  // which objects the session can Get/Put. GovCloud/China hit the limit sooner because those
  // ARN prefixes are longer, but commercial paths of the same length overflow too.
  static final String KMS_STATEMENT =
      """
      Effect: Allow
      Action: []
      Resource:
        - "*"
      """;

  private static final ObjectMapper JSON_MAPPER = new ObjectMapper();
  private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

  // This can support generating a policy across multiple buckets and paths, however, the assumed
  // role the policy is applied to for a scoped-session needs to have access across those buckets
  /**
   * Test helper: commercial {@link #AWS_PARTITION} (no role ARN or region). Production always calls
   * {@link #generatePolicy(Set, List, String, Region, boolean)}.
   */
  @SneakyThrows
  static String generatePolicy(
      Set<CredentialContext.Privilege> privileges, List<NormalizedURL> locations) {
    return generatePolicy(privileges, locations, null, null);
  }

  /**
   * Test helper: the AWS STS policy of {@link #generatePolicy(Set, List, String, Region, boolean)}.
   */
  static String generatePolicy(
      Set<CredentialContext.Privilege> privileges,
      List<NormalizedURL> locations,
      String roleArn,
      Region awsRegion) {
    return generatePolicy(privileges, locations, roleArn, awsRegion, /* isS3Compatible= */ false);
  }

  /**
   * Builds the AssumeRole session policy for the given locations.
   *
   * <p>For AWS STS, the IAM partition is taken from {@code roleArn} when that ARN is well-formed
   * ({@code arn:aws-us-gov:...} → {@code aws-us-gov}), then from the STS region catalog, then
   * commercial {@code aws}. The same partition is used for S3 resources and {@code kms:ViaService}
   * ({@code s3.*.amazonaws.com} vs {@code s3.*.amazonaws.com.cn}).
   *
   * <p>For S3-compatible STS, S3 resources use the commercial {@code aws} partition for {@code
   * arn:} roles (for example {@code arn:minio:iam:::...}), or a matching {@code prn:} S3 prefix
   * carrying the role's array and account fields when the role is a Pure Resource Name ({@code
   * prn::iam:<array>:<account>:<resource>} → {@code prn::s3:<array>:<account>:}). The KMS statement
   * is left out because its {@code kms:ViaService} condition key is specific to AWS and such stores
   * reject it.
   *
   * @param privileges the privileges to grant on {@code locations}
   * @param locations the locations to grant access to
   * @param roleArn the role being assumed
   * @param awsRegion the STS region
   * @param isS3Compatible whether the role is assumed on S3-compatible STS rather than AWS STS
   * @return the session policy JSON
   */
  @SneakyThrows
  public static String generatePolicy(
      Set<CredentialContext.Privilege> privileges,
      List<NormalizedURL> locations,
      String roleArn,
      Region awsRegion,
      boolean isS3Compatible) {
    PartitionMetadata partition =
        isS3Compatible ? commercialPartition() : iamPartition(roleArn, awsRegion);
    String s3Prefix = s3ResourcePrefix(roleArn, partition, isS3Compatible);
    JsonNode policyRoot = loadYaml(POLICY_STATEMENT);
    ArrayNode policyStatement = (ArrayNode) policyRoot.findPath("Statement");
    JsonNode operationsStatement = loadYaml(OPERATION_STATEMENT);
    policyStatement.add(operationsStatement);
    JsonNode kmsStatement = loadYaml(KMS_STATEMENT);
    ((ObjectNode) kmsStatement)
        .putObject("Condition")
        .putObject("StringLike")
        .put("kms:ViaService", kmsViaService(partition));

    // Add the appropriate S3 and KMS operations for the privileges requested
    ArrayNode actions = (ArrayNode) operationsStatement.findPath("Action");
    ArrayNode kmsActions = (ArrayNode) kmsStatement.findPath("Action");
    if (privileges.contains(CredentialContext.Privilege.UPDATE)) {
      UPDATE_ACTIONS.forEach(actions::add);
      UPDATE_KMS_ACTIONS.forEach(kmsActions::add);
    } else if (privileges.contains(CredentialContext.Privilege.SELECT)) {
      SELECT_ACTIONS.forEach(actions::add);
      SELECT_KMS_ACTIONS.forEach(kmsActions::add);
    } else {
      throw new NotAuthorizedException(
          String.format(
              "Can't generate policy for unknown privileges '%s' for locations: '%s'",
              privileges, locations));
    }

    // Group each location by s3 bucket it's located in, then for each
    // bucket, add the bucket arn for the listBucket and operations statements,
    // then add each path as a conditional prefix
    getBucketToPathsMap(locations)
        .forEach(
            (bucketName, paths) -> {
              JsonNode listStatement = loadYaml(BUCKET_STATEMENT);
              policyStatement.add(listStatement);

              ArrayNode bucketResource = (ArrayNode) listStatement.findPath("Resource");
              ArrayNode operationsResource = (ArrayNode) operationsStatement.findPath("Resource");
              bucketResource.add(s3Prefix + bucketName);

              ArrayNode conditionalPrefixes = (ArrayNode) listStatement.findPath("s3:prefix");
              paths.forEach(
                  path -> {
                    // remove any preceding forward slashes
                    String sanitizedPath = escapeIamSpecialCharacters(path.replaceAll("^/+", ""));

                    if (sanitizedPath.isEmpty()) {
                      conditionalPrefixes.add("*");
                      operationsResource.add(s3Prefix + bucketName + "/*");
                    } else {
                      conditionalPrefixes.add(sanitizedPath);
                      conditionalPrefixes.add(sanitizedPath + "/");
                      conditionalPrefixes.add(sanitizedPath + "/*");

                      operationsResource.add(s3Prefix + bucketName + "/" + sanitizedPath + "/*");
                      operationsResource.add(s3Prefix + bucketName + "/" + sanitizedPath);
                    }
                  });
            });

    // Appended after the per-bucket statements so that the position of the S3 statements
    // within the policy doesn't change
    if (!isS3Compatible) {
      policyStatement.add(kmsStatement);
    }

    return JSON_MAPPER.writeValueAsString(policyRoot);
  }

  /**
   * @return why AWS STS refuses this session policy, or empty if it fits
   */
  static Optional<String> sessionPolicyViolation(String policy) {
    return policy.length() <= MAX_SESSION_POLICY_LENGTH
        ? Optional.empty()
        : Optional.of(
            String.format(
                "its AWS STS session policy is %d characters, and the limit is %d",
                policy.length(), MAX_SESSION_POLICY_LENGTH));
  }

  /**
   * IAM partition for S3 ARNs and KMS conditions. Prefers the assumed role ARN (the session is
   * bound to that role's partition), then the STS region catalog, then commercial {@code aws}.
   */
  static PartitionMetadata iamPartition(String roleArn, Region awsRegion) {
    PartitionMetadata fromRole = partitionFromArn(roleArn);
    if (fromRole != null) {
      return fromRole;
    }
    return partitionFromRegion(awsRegion);
  }

  static PartitionMetadata partitionFromArn(String arn) {
    if (arn == null || arn.isBlank()) {
      return null;
    }
    try {
      String partition = Arn.fromString(arn).partition();
      if (partition == null || partition.isBlank()) {
        return null;
      }
      return PartitionMetadata.of(partition);
    } catch (RuntimeException e) {
      return null;
    }
  }

  static PartitionMetadata partitionFromRegion(Region awsRegion) {
    if (awsRegion == null) {
      return commercialPartition();
    }
    try {
      if (awsRegion.metadata() != null && awsRegion.metadata().partition() != null) {
        return awsRegion.metadata().partition();
      }
    } catch (RuntimeException ignored) {
      // Unknown regions fall through to commercial aws.
    }
    return commercialPartition();
  }

  private static String kmsViaService(PartitionMetadata partition) {
    String dnsSuffix = partition.dnsSuffix();
    if (dnsSuffix == null || dnsSuffix.isBlank()) {
      dnsSuffix = "aws-cn".equals(partition.id()) ? "amazonaws.com.cn" : "amazonaws.com";
    }
    return "s3.*." + dnsSuffix;
  }

  private static PartitionMetadata commercialPartition() {
    return PartitionMetadata.of(AWS_PARTITION);
  }

  /**
   * Derives the S3 resource prefix for a Pure Resource Name ({@code prn:}) role, or empty if {@code
   * roleArn} is not a 6-part PRN ({@code prn:<partition>:<service>:<array>:<account>:<resource>}
   * with non-empty service and resource). For example, {@code
   * prn::iam:array-id/local:obj-account-id/1:role/vend} becomes {@code
   * prn::s3:array-id/local:obj-account-id/1:}.
   *
   * @param roleArn the role identifier to inspect
   * @return the PRN S3 resource prefix ending with {@code :}, or empty if {@code roleArn} is not a
   *     well-formed PRN
   */
  public static Optional<String> prnS3ResourcePrefix(String roleArn) {
    if (roleArn == null || !roleArn.startsWith("prn:")) {
      return Optional.empty();
    }
    String[] parts = roleArn.split(":", 6);
    if (parts.length < 6 || parts[2].isEmpty() || parts[5].isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(String.format("prn:%s:s3:%s:%s:", parts[1], parts[3], parts[4]));
  }

  /**
   * Returns the S3 resource prefix for a session policy: the matching {@code prn:} prefix for an
   * S3-compatible PRN role, or {@code arn:<partition>:s3:::} otherwise.
   */
  static String s3ResourcePrefix(
      String roleArn, PartitionMetadata partition, boolean isS3Compatible) {
    if (isS3Compatible) {
      Optional<String> prnPrefix = prnS3ResourcePrefix(roleArn);
      if (prnPrefix.isPresent()) {
        return prnPrefix.get();
      }
    }
    return String.format("arn:%s:s3:::", partition.id());
  }

  /**
   * Makes an S3 path safe to include in an IAM policy.
   *
   * <p>S3 treats {@code *}, {@code ?}, and {@code $} as ordinary characters in object names. IAM
   * gives them special meanings:
   *
   * <ul>
   *   <li>{@code *} matches any number of characters. For example, {@code reports/*} matches every
   *       object under {@code reports/}.
   *   <li>{@code ?} matches exactly one character. For example, {@code file?.txt} matches {@code
   *       file1.txt}.
   *   <li>{@code ${...}} is a policy variable whose value IAM fills in when it evaluates the
   *       policy. For example, {@code ${aws:username}} is replaced with the caller's IAM username.
   * </ul>
   *
   * <p>Therefore, copying an S3 path directly into a policy could grant access to more objects than
   * the path names. AWS provides {@code ${*}}, {@code ${?}}, and {@code ${$}} to make IAM match the
   * literal {@code *}, {@code ?}, and {@code $} characters instead.
   *
   * <p>We replace {@code $} first because the replacements for {@code *} and {@code ?} also contain
   * a dollar sign.
   *
   * @see <a
   *     href="https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_variables.html">
   *     AWS documentation for IAM policy variables</a>
   */
  private static String escapeIamSpecialCharacters(String keyPrefix) {
    return keyPrefix.replace("$", "${$}").replace("*", "${*}").replace("?", "${?}");
  }

  private static Map<String, List<String>> getBucketToPathsMap(List<NormalizedURL> locations) {
    return locations.stream()
        .collect(
            Collectors.toMap(
                // Only bucket-name characters, so a "*" never widens the policy's ARNs.
                NormalizedURL::getS3Bucket,
                location -> new LinkedList<>(List.of(location.toUri().getPath())),
                (map, newPaths) -> {
                  map.addAll(newPaths);
                  return map;
                }));
  }

  @SneakyThrows
  private static JsonNode loadYaml(String s) {
    return YAML_MAPPER.readTree(s);
  }
}
