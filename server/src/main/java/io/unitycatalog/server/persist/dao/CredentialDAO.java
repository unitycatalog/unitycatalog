package io.unitycatalog.server.persist.dao;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.AwsIamRoleResponse;
import io.unitycatalog.server.model.AzureServicePrincipalRequest;
import io.unitycatalog.server.model.AzureServicePrincipalResponse;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialInfo;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.model.GcpServiceAccountKeyResponse;
import io.unitycatalog.server.model.GcpServiceAccountRequest;
import io.unitycatalog.server.model.GcpServiceAccountResponse;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.model.S3CompatibleAccessKeyResponse;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.persist.secret.CredentialSecretStore.SecretContext;
import io.unitycatalog.server.service.CredentialService;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.GcpServiceAccountKeys;
import io.unitycatalog.server.utils.PureResourceNames;
import io.unitycatalog.server.utils.ValidationUtils;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;
import org.hibernate.annotations.DynamicUpdate;

/**
 * Data Access Object for storing cloud provider credentials in Unity Catalog. The credential
 * payload is stored as JSON text in the {@code credential} column, with the {@code credentialType}
 * discriminator indicating how to deserialize it.
 *
 * @see CredentialService
 * @see AwsCredentialVendor
 */
@Entity
@DynamicUpdate
@Table(name = "uc_credentials")
// Lombok
@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@SuperBuilder
@EqualsAndHashCode(callSuper = true)
public class CredentialDAO extends IdentifiableDAO {
  private static ObjectMapper objectMapper = new ObjectMapper();
  // Write-only request fields: each is stored, encrypted, in the blob next to the fields of its
  // response type and dropped when the blob is read back as a response.
  private static final String SECRET_ACCESS_KEY_FIELD = "secret_access_key";
  private static final String PRIVATE_KEY_FIELD = "private_key";
  private static final String CLIENT_SECRET_FIELD = "client_secret";
  // A Google service account key has an email of under 100 characters, a key id of 40, and an RSA
  // private key of about 1.7 KB in PEM; these leave room without storing an unbounded value.
  private static final int MAX_GCP_FIELD_LENGTH = 1024;
  private static final int MAX_GCP_PRIVATE_KEY_LENGTH = 4096;
  // Microsoft Entra ID directory and application IDs are UUIDs (36 characters) and client secrets
  // are short opaque strings; these bounds match GCP and prevent storing unbounded values.
  private static final int MAX_AZURE_FIELD_LENGTH = 1024;
  private static final int MAX_AZURE_CLIENT_SECRET_LENGTH = 4096;
  private static final List<String> WRITE_ONLY_FIELDS =
      List.of(SECRET_ACCESS_KEY_FIELD, PRIVATE_KEY_FIELD, CLIENT_SECRET_FIELD);

  public enum CredentialType {
    AWS_IAM_ROLE("aws_iam_role", false, false, false),
    AZURE_SERVICE_PRINCIPAL("azure_service_principal", true, false, true),
    GCP_SERVICE_ACCOUNT("gcp_service_account", false, true, true),
    GCP_SERVICE_ACCOUNT_KEY("gcp_service_account_key", true, true, true),
    S3_COMPATIBLE("s3_compatible_access_key", true, false, true);
    // Add other types as necessary

    private final String apiName;
    private final boolean hasStoredSecret;
    private final boolean gcp;
    private final boolean bindsByFingerprint;

    CredentialType(
        String apiName, boolean hasStoredSecret, boolean gcp, boolean bindsByFingerprint) {
      this.apiName = apiName;
      this.hasStoredSecret = hasStoredSecret;
      this.gcp = gcp;
      this.bindsByFingerprint = bindsByFingerprint;
    }

    /** The OpenAPI field name for this credential type. */
    public String apiName() {
      return apiName;
    }

    /** Returns whether credentials of this type store an encrypted secret in the database. */
    public boolean hasStoredSecret() {
      return hasStoredSecret;
    }

    /** Returns all credential types that store an encrypted secret in the database. */
    public static List<CredentialType> withStoredSecret() {
      return Arrays.stream(values()).filter(CredentialType::hasStoredSecret).toList();
    }

    /** Whether this credential type accesses Google Cloud Storage ({@code gs://}) paths only. */
    public boolean isGcp() {
      return gcp;
    }

    /**
     * Whether cached vended tokens for this credential type are keyed by {@code (id,
     * credentialFingerprint)} rather than by AWS IAM role fields.
     */
    public boolean bindsByFingerprint() {
      return bindsByFingerprint;
    }
  }

  @Column(name = "credential_type", nullable = false)
  @Enumerated(EnumType.STRING)
  // No direct setter from outside
  @Setter(AccessLevel.NONE)
  private CredentialType credentialType;

  // Text, not a large object; the length makes it mediumtext rather than tinytext on MySQL.
  @Column(name = "credential", nullable = false, length = 16777215)
  // No direct access from outside
  @Getter(AccessLevel.NONE)
  @Setter(AccessLevel.NONE)
  private String credential;

  @Column(name = "purpose", nullable = false)
  private CredentialPurpose purpose;

  @Column(name = "comment", length = 65536)
  private String comment;

  @Column(name = "owner")
  private String owner;

  @Column(name = "created_at", nullable = false)
  private Date createdAt;

  @Column(name = "created_by")
  private String createdBy;

  @Column(name = "updated_at")
  private Date updatedAt;

  @Column(name = "updated_by")
  private String updatedBy;

  /**
   * @param createRequest the request to create the credential from
   * @param callerId the principal creating it
   * @param secretStore keeps the credential's secret values
   * @return the new credential
   */
  public static CredentialDAO from(
      CreateCredentialRequest createRequest, String callerId, CredentialSecretStore secretStore) {
    Date now = new Date();
    CredentialDAO dao =
        CredentialDAO.builder()
            .id(UUID.randomUUID())
            .name(createRequest.getName())
            .purpose(createRequest.getPurpose())
            .comment(createRequest.getComment())
            .owner(callerId)
            .createdAt(now)
            .createdBy(callerId)
            .updatedAt(now)
            .updatedBy(callerId)
            .build();
    ValidationUtils.checkArgument(
        Stream.of(
                    createRequest.getAwsIamRole(),
                    createRequest.getS3CompatibleAccessKey(),
                    createRequest.getGcpServiceAccountKey(),
                    createRequest.getGcpServiceAccount(),
                    createRequest.getAzureServicePrincipal())
                .filter(Objects::nonNull)
                .count()
            == 1,
        "Specify exactly one of aws_iam_role, s3_compatible_access_key, gcp_service_account_key,"
            + " gcp_service_account and azure_service_principal.");
    if (createRequest.getAwsIamRole() != null) {
      dao.setAwsIamRole(createRequest.getAwsIamRole());
    } else if (createRequest.getS3CompatibleAccessKey() != null) {
      dao.setS3CompatibleAccessKey(createRequest.getS3CompatibleAccessKey(), secretStore);
    } else if (createRequest.getGcpServiceAccountKey() != null) {
      dao.setGcpServiceAccountKey(createRequest.getGcpServiceAccountKey(), secretStore);
    } else if (createRequest.getGcpServiceAccount() != null) {
      dao.setGcpServiceAccount(createRequest.getGcpServiceAccount());
    } else {
      dao.setAzureServicePrincipal(createRequest.getAzureServicePrincipal(), secretStore);
    }
    return dao;
  }

  public CredentialInfo toCredentialInfo(Optional<String> masterAwsIamRoleArn) {
    return toCredentialInfo(masterAwsIamRoleArn, Optional.empty());
  }

  public CredentialInfo toCredentialInfo(
      Optional<String> masterAwsIamRoleArn, Optional<String> masterGcpServiceAccountEmail) {
    CredentialInfo credentialInfo =
        new CredentialInfo()
            .id(getId().toString())
            .name(getName())
            .purpose(purpose)
            .comment(comment)
            .owner(owner)
            .createdAt(createdAt.getTime())
            .createdBy(createdBy)
            .updatedAt(updatedAt != null ? updatedAt.getTime() : null)
            .updatedBy(updatedBy);
    switch (credentialType) {
      case AWS_IAM_ROLE:
        AwsIamRoleResponse awsIamRole = getAwsIamRoleResponse();
        masterAwsIamRoleArn.ifPresent(awsIamRole::setUnityCatalogIamArn);
        credentialInfo.setAwsIamRole(awsIamRole);
        break;
      case S3_COMPATIBLE:
        credentialInfo.setS3CompatibleAccessKey(getS3CompatibleAccessKeyResponse());
        break;
      case GCP_SERVICE_ACCOUNT_KEY:
        credentialInfo.setGcpServiceAccountKey(getGcpServiceAccountKeyResponse());
        break;
      case GCP_SERVICE_ACCOUNT:
        GcpServiceAccountResponse gcpServiceAccount = getGcpServiceAccountResponse();
        masterGcpServiceAccountEmail.ifPresent(
            gcpServiceAccount::setUnityCatalogServiceAccountEmail);
        credentialInfo.setGcpServiceAccount(gcpServiceAccount);
        break;
      case AZURE_SERVICE_PRINCIPAL:
        credentialInfo.setAzureServicePrincipal(getAzureServicePrincipalResponse());
        break;
      default:
        throw new IllegalArgumentException("Unknown credential type: " + credentialType);
    }
    return credentialInfo;
  }

  private ObjectNode readCredential(CredentialType expectedType) {
    if (getCredentialType() != expectedType) {
      // Mismatch credential type.
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          String.format("Storage credential '%s' is not %s.", getName(), expectedType));
    }
    // A stored value that does not parse is the server's fault, not the caller's.
    JsonNode stored;
    try {
      stored = objectMapper.readTree(credential);
    } catch (JsonProcessingException e) {
      throw unreadable(expectedType, e);
    }
    if (!(stored instanceof ObjectNode object)) {
      throw unreadable(expectedType, null);
    }
    return object;
  }

  private BaseException unreadable(CredentialType expectedType, Throwable cause) {
    return new BaseException(
        ErrorCode.INTERNAL,
        String.format("Stored credential '%s' of type %s cannot be read.", getName(), expectedType),
        cause);
  }

  /** Parses the stored credential as its API response, without the write-only field. */
  private <T> T parseCredential(CredentialType expectedType, Class<T> clazz) {
    ObjectNode stored = readCredential(expectedType);
    WRITE_ONLY_FIELDS.forEach(stored::remove);
    try {
      return objectMapper.treeToValue(stored, clazz);
    } catch (JsonProcessingException e) {
      throw unreadable(expectedType, e);
    }
  }

  /**
   * Stores an {@code aws_iam_role} credential, replacing the stored credential. The role's trust
   * policy names the external ID, so it stays the same while the role does and is new for a new
   * role. A stored role without an external ID, as earlier releases could store, gets a new one. A
   * stored role that cannot be read fails the update instead of being replaced, since its external
   * ID, which a trust policy may name, would be lost.
   *
   * @param awsIamRole the credential to store
   */
  public void setAwsIamRole(AwsIamRoleRequest awsIamRole) {
    AwsIamRoleResponse stored =
        credentialType == CredentialType.AWS_IAM_ROLE ? getAwsIamRoleResponse() : null;
    String externalId =
        stored != null
                && stored.getExternalId() != null
                && Objects.equals(awsIamRole.getRoleArn(), stored.getRoleArn())
            ? stored.getExternalId()
            : UUID.randomUUID().toString();
    setCredential(
        CredentialType.AWS_IAM_ROLE,
        new AwsIamRoleResponse().roleArn(awsIamRole.getRoleArn()).externalId(externalId));
  }

  /**
   * Validates an {@code s3_compatible_access_key} credential and stores it, replacing the stored
   * credential; its {@code secret_access_key} goes through {@code secretStore}, bound to this
   * credential's id.
   *
   * @param accessKey the credential to store
   * @param secretStore keeps its {@code secret_access_key}
   */
  public void setS3CompatibleAccessKey(
      S3CompatibleAccessKeyRequest accessKey, CredentialSecretStore secretStore) {
    validateS3CompatibleAccessKey(accessKey);
    ObjectNode stored = objectMapper.valueToTree(fromS3CompatibleAccessKeyRequest(accessKey));
    stored.put(
        SECRET_ACCESS_KEY_FIELD,
        secretStore.store(accessKey.getSecretAccessKey(), getS3SecretAccessKeyContext()));
    setCredential(CredentialType.S3_COMPATIBLE, stored);
  }

  private static void validateS3CompatibleAccessKey(S3CompatibleAccessKeyRequest accessKey) {
    ValidationUtils.checkArgument(
        accessKey.getAccessKeyId() != null && !accessKey.getAccessKeyId().isEmpty(),
        "s3_compatible_access_key.access_key_id is required.");
    ValidationUtils.checkArgument(
        accessKey.getSecretAccessKey() != null && !accessKey.getSecretAccessKey().isEmpty(),
        "s3_compatible_access_key.secret_access_key is required.");
    // role_arn turns STS on, and sts_endpoint only says where it is.
    // Sent unchanged as AssumeRole's RoleArn.
    String roleArn = accessKey.getRoleArn();
    ValidationUtils.checkArgument(
        roleArn == null
            || roleArn.startsWith("arn:")
            || PureResourceNames.s3ResourcePrefix(roleArn).isPresent(),
        "s3_compatible_access_key.role_arn must be the ARN or PRN of the role to assume, such as"
            + " arn:aws:iam:::role/uc-tables or"
            + " prn::iam:array-id/local:obj-account-id/1:role/uc-tables.");
    ValidationUtils.checkArgument(
        accessKey.getStsEndpoint() == null || accessKey.getRoleArn() != null,
        "s3_compatible_access_key.sts_endpoint is allowed only with role_arn.");
  }

  /**
   * Validates a {@code gcp_service_account_key} credential and stores it, replacing the stored
   * credential; its {@code private_key} goes through {@code secretStore}, bound to this
   * credential's id.
   *
   * @param key the credential to store
   * @param secretStore keeps its {@code private_key}
   */
  public void setGcpServiceAccountKey(
      GcpServiceAccountKeyRequest key, CredentialSecretStore secretStore) {
    validateGcpServiceAccountKey(key);
    ObjectNode stored = objectMapper.valueToTree(fromGcpServiceAccountKeyRequest(key));
    stored.put(
        PRIVATE_KEY_FIELD, secretStore.store(key.getPrivateKey(), getGcpPrivateKeyContext()));
    setCredential(CredentialType.GCP_SERVICE_ACCOUNT_KEY, stored);
  }

  private static void validateGcpServiceAccountKey(GcpServiceAccountKeyRequest key) {
    ValidationUtils.checkArgument(
        key.getEmail() != null && !key.getEmail().isBlank(),
        "gcp_service_account_key.email is required.");
    ValidationUtils.checkArgument(
        key.getPrivateKeyId() != null && !key.getPrivateKeyId().isBlank(),
        "gcp_service_account_key.private_key_id is required.");
    ValidationUtils.checkArgument(
        key.getPrivateKey() != null && !key.getPrivateKey().isBlank(),
        "gcp_service_account_key.private_key is required.");
    checkLength("gcp_service_account_key", "email", key.getEmail(), MAX_GCP_FIELD_LENGTH);
    checkLength(
        "gcp_service_account_key", "private_key_id", key.getPrivateKeyId(), MAX_GCP_FIELD_LENGTH);
    checkLength(
        "gcp_service_account_key", "private_key", key.getPrivateKey(), MAX_GCP_PRIVATE_KEY_LENGTH);
    try {
      GcpServiceAccountKeys.credentialsOf(key);
    } catch (IOException | RuntimeException e) {
      // The key is not part of the message.
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "gcp_service_account_key.private_key is not a PEM-encoded PKCS#8 private key.");
    }
  }

  /**
   * Validates a {@code gcp_service_account} credential and stores its normalized target service
   * account email, replacing the stored credential. No secret is stored.
   *
   * @param gcpServiceAccount the credential to store
   */
  public void setGcpServiceAccount(GcpServiceAccountRequest gcpServiceAccount) {
    String email = normalizeAndValidateGcpServiceAccountEmail(gcpServiceAccount);
    setCredential(
        CredentialType.GCP_SERVICE_ACCOUNT,
        new GcpServiceAccountResponse().serviceAccountEmail(email));
  }

  /**
   * Validates {@code gcp_service_account.service_account_email} and returns it in lowercase so
   * equivalent Google Cloud service account emails are stored and compared consistently.
   */
  public static String normalizeAndValidateGcpServiceAccountEmail(
      GcpServiceAccountRequest gcpServiceAccount) {
    String email = gcpServiceAccount.getServiceAccountEmail();
    ValidationUtils.checkArgument(
        email != null && !email.isBlank(),
        "gcp_service_account.service_account_email is required.");
    checkLength("gcp_service_account", "service_account_email", email, MAX_GCP_FIELD_LENGTH);
    ValidationUtils.checkArgument(
        GcpApplicationDefaultCredentials.isValidServiceAccountEmail(email),
        "gcp_service_account.service_account_email must be a valid Google Cloud service account"
            + " email.");
    return email.toLowerCase(Locale.ROOT);
  }

  private static void checkLength(String prefix, String field, String value, int maxLength) {
    ValidationUtils.checkArgument(
        value.length() <= maxLength,
        String.format("%s.%s is longer than %d characters.", prefix, field, maxLength));
  }

  /**
   * Validates an {@code azure_service_principal} credential and stores it, replacing the stored
   * credential; its {@code client_secret} goes through {@code secretStore}, bound to this
   * credential's id.
   *
   * @param sp the credential to store
   * @param secretStore keeps its {@code client_secret}
   */
  private void setAzureServicePrincipal(
      AzureServicePrincipalRequest sp, CredentialSecretStore secretStore) {
    validateAzureServicePrincipal(sp);
    ObjectNode stored = objectMapper.valueToTree(fromAzureServicePrincipalRequest(sp));
    stored.put(
        CLIENT_SECRET_FIELD,
        secretStore.store(sp.getClientSecret(), getAzureClientSecretContext()));
    setCredential(CredentialType.AZURE_SERVICE_PRINCIPAL, stored);
  }

  private static void validateAzureServicePrincipal(AzureServicePrincipalRequest sp) {
    ValidationUtils.checkArgument(
        sp.getDirectoryId() != null && !sp.getDirectoryId().isBlank(),
        "azure_service_principal.directory_id is required.");
    ValidationUtils.checkArgument(
        sp.getApplicationId() != null && !sp.getApplicationId().isBlank(),
        "azure_service_principal.application_id is required.");
    ValidationUtils.checkArgument(
        sp.getClientSecret() != null && !sp.getClientSecret().isBlank(),
        "azure_service_principal.client_secret is required.");
    checkLength(
        "azure_service_principal", "directory_id", sp.getDirectoryId(), MAX_AZURE_FIELD_LENGTH);
    checkLength(
        "azure_service_principal", "application_id", sp.getApplicationId(), MAX_AZURE_FIELD_LENGTH);
    checkLength(
        "azure_service_principal",
        "client_secret",
        sp.getClientSecret(),
        MAX_AZURE_CLIENT_SECRET_LENGTH);
  }

  private <T> void setCredential(CredentialType type, T inputCredential) {
    credentialType = type;
    try {
      credential = objectMapper.writeValueAsString(inputCredential);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException(
          "Failed to parse credential of " + inputCredential.getClass().getSimpleName(), e);
    }
  }

  private static S3CompatibleAccessKeyResponse fromS3CompatibleAccessKeyRequest(
      S3CompatibleAccessKeyRequest accessKey) {
    // An sts_endpoint not set stays absent, and AssumeRole goes to the endpoint of the requested
    // path's external location at vend time.
    return new S3CompatibleAccessKeyResponse()
        .accessKeyId(accessKey.getAccessKeyId())
        .stsEndpoint(
            accessKey.getStsEndpoint() == null
                ? null
                : ValidationUtils.normalizeHttpUrl(
                    accessKey.getStsEndpoint(), "s3_compatible_access_key.sts_endpoint"))
        .roleArn(accessKey.getRoleArn());
  }

  private static GcpServiceAccountKeyResponse fromGcpServiceAccountKeyRequest(
      GcpServiceAccountKeyRequest key) {
    return new GcpServiceAccountKeyResponse()
        .email(key.getEmail())
        .privateKeyId(key.getPrivateKeyId());
  }

  private static AzureServicePrincipalResponse fromAzureServicePrincipalRequest(
      AzureServicePrincipalRequest sp) {
    return new AzureServicePrincipalResponse()
        .directoryId(sp.getDirectoryId())
        .applicationId(sp.getApplicationId());
  }

  public AwsIamRoleResponse getAwsIamRoleResponse() {
    return parseCredential(CredentialType.AWS_IAM_ROLE, AwsIamRoleResponse.class);
  }

  public S3CompatibleAccessKeyResponse getS3CompatibleAccessKeyResponse() {
    return parseCredential(CredentialType.S3_COMPATIBLE, S3CompatibleAccessKeyResponse.class);
  }

  public GcpServiceAccountKeyResponse getGcpServiceAccountKeyResponse() {
    return parseCredential(
        CredentialType.GCP_SERVICE_ACCOUNT_KEY, GcpServiceAccountKeyResponse.class);
  }

  public GcpServiceAccountResponse getGcpServiceAccountResponse() {
    return parseCredential(CredentialType.GCP_SERVICE_ACCOUNT, GcpServiceAccountResponse.class);
  }

  public AzureServicePrincipalResponse getAzureServicePrincipalResponse() {
    return parseCredential(
        CredentialType.AZURE_SERVICE_PRINCIPAL, AzureServicePrincipalResponse.class);
  }

  /**
   * @param secretStore the store that keeps it
   * @return the write-only {@code secret_access_key} of an {@code s3_compatible_access_key}
   *     credential
   */
  public String getS3SecretAccessKey(CredentialSecretStore secretStore) {
    JsonNode stored = readCredential(CredentialType.S3_COMPATIBLE).get(SECRET_ACCESS_KEY_FIELD);
    if (stored == null || !stored.isTextual()) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          String.format("Storage credential '%s' has no stored secret_access_key.", getName()));
    }
    return secretStore.load(stored.asText(), getS3SecretAccessKeyContext());
  }

  /**
   * @return a fingerprint of the stored credential: any change of its payload changes it, while
   *     changes of other fields, such as the comment, keep it
   */
  public String getCredentialFingerprint() {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(credential.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** What the {@code secret_access_key} belongs to, for its store. */
  public SecretContext getS3SecretAccessKeyContext() {
    return new SecretContext(getId(), getName(), SECRET_ACCESS_KEY_FIELD);
  }

  /**
   * @param secretStore the store that keeps it
   * @return the write-only {@code private_key} of a {@code gcp_service_account_key} credential
   */
  public String getGcpPrivateKey(CredentialSecretStore secretStore) {
    JsonNode stored = readCredential(CredentialType.GCP_SERVICE_ACCOUNT_KEY).get(PRIVATE_KEY_FIELD);
    if (stored == null || !stored.isTextual()) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          String.format("Storage credential '%s' has no stored private_key.", getName()));
    }
    return secretStore.load(stored.asText(), getGcpPrivateKeyContext());
  }

  /** What the {@code private_key} belongs to, for its store. */
  public SecretContext getGcpPrivateKeyContext() {
    return new SecretContext(getId(), getName(), PRIVATE_KEY_FIELD);
  }

  /**
   * @param secretStore the store that keeps it
   * @return the write-only {@code client_secret} of an {@code azure_service_principal} credential
   */
  public String getAzureClientSecret(CredentialSecretStore secretStore) {
    JsonNode stored =
        readCredential(CredentialType.AZURE_SERVICE_PRINCIPAL).get(CLIENT_SECRET_FIELD);
    if (stored == null || !stored.isTextual()) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          String.format("Storage credential '%s' has no stored client_secret.", getName()));
    }
    return secretStore.load(stored.asText(), getAzureClientSecretContext());
  }

  /** What the {@code client_secret} belongs to, for its store. */
  private SecretContext getAzureClientSecretContext() {
    return new SecretContext(getId(), getName(), CLIENT_SECRET_FIELD);
  }

  /**
   * @param secretStore the store that keeps it
   * @return whether this credential holds a secret that {@code secretStore} would store differently
   */
  public boolean hasOutdatedSecret(CredentialSecretStore secretStore) {
    JsonNode stored = readCredential(credentialType).get(secretField());
    return stored != null && stored.isTextual() && secretStore.isOutdated(stored.asText());
  }

  /**
   * @param secretStore the store that keeps it
   * @return the secret of an {@code s3_compatible_access_key}, {@code gcp_service_account_key}, or
   *     {@code azure_service_principal} credential
   */
  public String getSecret(CredentialSecretStore secretStore) {
    return switch (credentialType) {
      case S3_COMPATIBLE -> getS3SecretAccessKey(secretStore);
      case GCP_SERVICE_ACCOUNT_KEY -> getGcpPrivateKey(secretStore);
      case AZURE_SERVICE_PRINCIPAL -> getAzureClientSecret(secretStore);
      default ->
          throw new IllegalStateException(
              "Credential type does not hold a stored secret: " + credentialType);
    };
  }

  /**
   * Stores the secret of an {@code s3_compatible_access_key}, {@code gcp_service_account_key}, or
   * {@code azure_service_principal} credential again, such as to encrypt it with the current key;
   * the other fields stay as they are.
   *
   * @param secret the secret, as {@link #getSecret} returns it
   * @param secretStore the store that keeps it
   */
  public void storeSecret(String secret, CredentialSecretStore secretStore) {
    ObjectNode stored = readCredential(credentialType);
    String field = secretField();
    stored.put(field, secretStore.store(secret, new SecretContext(getId(), getName(), field)));
    setCredential(credentialType, stored);
  }

  private String secretField() {
    return switch (credentialType) {
      case S3_COMPATIBLE -> SECRET_ACCESS_KEY_FIELD;
      case GCP_SERVICE_ACCOUNT_KEY -> PRIVATE_KEY_FIELD;
      case AZURE_SERVICE_PRINCIPAL -> CLIENT_SECRET_FIELD;
      default ->
          throw new IllegalStateException(
              "Credential type does not hold a stored secret: " + credentialType);
    };
  }
}
