package io.unitycatalog.server.service.credential.aws;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

@Getter
@Builder
@ToString
public class S3StorageConfig {
  private final String bucketPath;
  private final String region;
  private final String awsRoleArn;
  private final String accessKey;
  private final String secretKey;
  private final String sessionToken;
  private final String credentialGenerator;
  // S3 endpoint of S3-compatible storage for a per-bucket config; null for AWS S3.
  private final String endpoint;
  // STS endpoint of S3-compatible storage; null for AWS STS.
  private final String stsEndpoint;
}
