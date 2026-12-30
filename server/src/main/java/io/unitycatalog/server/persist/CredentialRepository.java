package io.unitycatalog.server.persist;

import com.google.auth.oauth2.GoogleCredentials;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialInfo;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.ListCredentialsResponse;
import io.unitycatalog.server.model.UpdateCredentialRequest;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO.CredentialType;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.secret.CredentialSecretStore;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.IOException;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CredentialRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(CredentialRepository.class);
  // Each attempt waits this long for a row lock, not the database's lock timeout, which can be
  // forever, so a held lock delays the startup by a few seconds at most.
  private static final int REENCRYPT_LOCK_TIMEOUT_SECONDS = 2;
  private static final int REENCRYPT_ATTEMPTS = 3;
  private static final long GCP_MASTER_EMAIL_FAILURE_BACKOFF_NANOS =
      Duration.ofSeconds(60).toNanos();
  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private final ServerProperties serverProperties;
  private final CredentialSecretStore secretStore;
  private final GcpApplicationDefaultCredentials gcpDefaultCredentials;
  // Cached server GCP service account email resolved from Application Default Credentials.
  // null means not yet resolved; Optional.empty() means ADC loaded cleanly without a service
  // account email (for example, user credentials or direct WIF).
  private final AtomicReference<Optional<String>> cachedGcpMasterServiceAccountEmail =
      new AtomicReference<>();
  // Monotonic deadline (System.nanoTime()) until which failed best-effort read/update lookups
  // skip retrying ADC. Null when no failure backoff is active.
  private final AtomicReference<Long> gcpMasterEmailFailureRetryAfterNanos =
      new AtomicReference<>();
  private static final PagedListingHelper<CredentialDAO> LISTING_HELPER =
      new PagedListingHelper<>(CredentialDAO.class);

  public CredentialRepository(
      Repositories repositories, SessionFactory sessionFactory, ServerProperties serverProperties) {
    this(
        repositories,
        sessionFactory,
        serverProperties,
        CredentialSecretStore.from(serverProperties),
        GcpApplicationDefaultCredentials.DEFAULT);
  }

  public CredentialRepository(
      Repositories repositories,
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      GcpApplicationDefaultCredentials gcpDefaultCredentials) {
    this(
        repositories,
        sessionFactory,
        serverProperties,
        CredentialSecretStore.from(serverProperties),
        gcpDefaultCredentials);
  }

  /**
   * @param secretStore keeps the secret values of credentials
   */
  CredentialRepository(
      Repositories repositories,
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CredentialSecretStore secretStore) {
    this(
        repositories,
        sessionFactory,
        serverProperties,
        secretStore,
        GcpApplicationDefaultCredentials.DEFAULT);
  }

  /**
   * @param secretStore keeps the secret values of credentials
   * @param gcpDefaultCredentials loads the server's GCP Application Default Credentials
   */
  CredentialRepository(
      Repositories repositories,
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CredentialSecretStore secretStore,
      GcpApplicationDefaultCredentials gcpDefaultCredentials) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
    this.serverProperties = serverProperties;
    this.secretStore = secretStore;
    this.gcpDefaultCredentials =
        Objects.requireNonNullElse(gcpDefaultCredentials, GcpApplicationDefaultCredentials.DEFAULT);
  }

  public CredentialInfo addCredential(CreateCredentialRequest createCredentialRequest) {
    ValidationUtils.validateSqlObjectName(createCredentialRequest.getName());
    ValidationUtils.checkArgument(
        createCredentialRequest.getPurpose() != null, "purpose is required.");
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    CredentialDAO dao = CredentialDAO.from(createCredentialRequest, callerId, secretStore);
    boolean isGcpServiceAccount = dao.getCredentialType() == CredentialType.GCP_SERVICE_ACCOUNT;
    // Validate server ADC and resolve its service account email before opening a DB transaction.
    // Do not call IAM generateAccessToken here: administrators create the credential first to learn
    // unity_catalog_service_account_email and claim service_account_email, then grant TokenCreator.
    Optional<String> gcpMasterServiceAccountEmail =
        isGcpServiceAccount ? checkAndResolveGcpMasterServiceAccountEmail() : Optional.empty();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (isGcpServiceAccount) {
            lockGcpServiceAccountEmails(session);
          }
          if (getCredentialDAO(session, createCredentialRequest.getName()) != null) {
            throw new BaseException(
                ErrorCode.STORAGE_CREDENTIAL_ALREADY_EXISTS,
                "Storage credential already exists: " + createCredentialRequest.getName());
          }
          if (isGcpServiceAccount) {
            validateGcpServiceAccountEmailUnique(
                session,
                dao.getGcpServiceAccountResponse().getServiceAccountEmail(),
                Optional.empty());
          }
          session.persist(dao);
          repositories.getOwnershipRepository().initializeOwner(session, dao.getId(), callerId);
          LOGGER.info("Added storage credential: {}", dao.getName());
          return dao.toCredentialInfo(getAwsS3MasterRoleArn(), gcpMasterServiceAccountEmail);
        },
        "Failed to add storage credential",
        /* readOnly= */ false,
        isGcpServiceAccount
            ? Optional.of(Connection.TRANSACTION_READ_COMMITTED)
            : Optional.empty());
  }

  public CredentialInfo getCredential(String name) {
    CredentialInfo info =
        TransactionManager.executeWithTransaction(
            sessionFactory,
            session -> {
              CredentialDAO dao = getCredentialDAO(session, name);
              if (dao == null) {
                throw new BaseException(
                    ErrorCode.NOT_FOUND, "Storage credential not found: " + name);
              }
              LOGGER.info("Retrieved storage credential: {}", name);
              return dao.toCredentialInfo(getAwsS3MasterRoleArn());
            },
            "Failed to get storage credential",
            /* readOnly= */ true);
    populateGcpMasterServiceAccountEmail(List.of(info));
    return info;
  }

  /**
   * Resolves a storage credential's UUID from the database without deserializing its credential
   * payload (for example, authorization checks that only need the resource ID).
   */
  public String getCredentialId(String name) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          CredentialDAO dao = getCredentialDAO(session, name);
          if (dao == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "Storage credential not found: " + name);
          }
          return dao.getId().toString();
        },
        "Failed to get storage credential",
        /* readOnly= */ true);
  }

  /** Returns null if the credential no longer exists, e.g. after a force delete. */
  protected String getCredentialName(Session session, UUID id) {
    CredentialDAO credentialDAO = session.get(CredentialDAO.class, id);
    return credentialDAO == null ? null : credentialDAO.getName();
  }

  protected CredentialDAO getCredentialDAO(Session session, String name) {
    Query<CredentialDAO> query =
        session.createQuery("FROM CredentialDAO WHERE name = :value", CredentialDAO.class);
    query.setParameter("value", name);
    query.setMaxResults(1);
    return query.uniqueResult();
  }

  /**
   * Reads the credential with a write lock on its row until the transaction ends. A credential
   * update and an external location change on the same credential both take it before checking the
   * credential's type against its locations, so one waits for the other and checks its committed
   * result.
   *
   * @return the credential, or null if none has the name
   */
  CredentialDAO getCredentialDAOForUpdate(Session session, String name) {
    return RepositoryUtils.getForUpdateByName(session, CredentialDAO.class, name);
  }

  public ListCredentialsResponse listCredentials(
      Optional<CredentialPurpose> purpose,
      Optional<Integer> maxResults,
      Optional<String> pageToken) {
    ListCredentialsResponse response =
        TransactionManager.executeWithTransaction(
            sessionFactory,
            session -> {
              List<CredentialDAO> daoList =
                  LISTING_HELPER.listEntity(
                      session,
                      maxResults,
                      pageToken,
                      /* parentEntityId= */ null,
                      purpose.map(
                          p -> root -> session.getCriteriaBuilder().equal(root.get("purpose"), p)));
              String nextPageToken = LISTING_HELPER.getNextPageToken(daoList, maxResults);
              List<CredentialInfo> results = new ArrayList<>();
              for (CredentialDAO dao : daoList) {
                try {
                  results.add(dao.toCredentialInfo(getAwsS3MasterRoleArn()));
                } catch (Exception e) {
                  // Skip credentials that can't be processed
                  LOGGER.error("Failed to process credential: {}", dao.getName(), e);
                }
              }
              return new ListCredentialsResponse()
                  .credentials(results)
                  .nextPageToken(nextPageToken);
            },
            "Failed to list storage credentials",
            /* readOnly= */ true);
    populateGcpMasterServiceAccountEmail(response.getCredentials());
    return response;
  }

  public CredentialInfo updateCredential(String name, UpdateCredentialRequest updateCredential) {
    return updateCredential(name, updateCredential, () -> {});
  }

  public CredentialInfo updateCredential(
      String name, UpdateCredentialRequest updateCredential, Runnable beforeCommit) {
    long requestedTypeCount =
        Stream.of(
                updateCredential.getAwsIamRole(),
                updateCredential.getS3CompatibleAccessKey(),
                updateCredential.getGcpServiceAccountKey(),
                updateCredential.getGcpServiceAccount())
            .filter(Objects::nonNull)
            .count();
    ValidationUtils.checkArgument(
        requestedTypeCount <= 1,
        "Specify at most one of aws_iam_role, s3_compatible_access_key, gcp_service_account_key"
            + " and gcp_service_account.");
    if (updateCredential.getNewName() != null) {
      ValidationUtils.validateSqlObjectName(updateCredential.getNewName());
    }
    String normalizedGcpEmail =
        updateCredential.getGcpServiceAccount() != null
            ? CredentialDAO.normalizeAndValidateGcpServiceAccountEmail(
                updateCredential.getGcpServiceAccount())
            : null;
    String callerId = IdentityUtils.findPrincipalEmailAddress();
    // Use only the already-cached server GCP service account email on updates (no lazy ADC lookup)
    // so committed updates return immediately before CredentialService reloads ownership policies.
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          // Lock the metastore before the credential row to keep the same lock order as
          // ExternalLocationRepository (metastore -> location -> credential).
          if (normalizedGcpEmail != null) {
            lockGcpServiceAccountEmails(session);
          }
          CredentialDAO existingCredential = getCredentialDAOForUpdate(session, name);
          if (existingCredential == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "Storage credential not found: " + name);
          }

          // An Azure service principal can only be used for abfss:// paths, and its secret cannot
          // be updated through this endpoint. GCP credentials can only be used for gs:// paths, so
          // updates cannot switch to or from gcp_service_account_key or gcp_service_account.
          CredentialType requestedType = requestedCredentialType(updateCredential);
          if (requestedType != null && requestedType != existingCredential.getCredentialType()) {
            CredentialType existingType = existingCredential.getCredentialType();
            if (existingType == CredentialType.AZURE_SERVICE_PRINCIPAL) {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format(
                      "Storage credential '%s' is an azure_service_principal credential, so %s"
                          + " cannot be set on it.",
                      name, otherUpdatableCredentialTypeNames(existingType)));
            }
            if (existingType.isGcp()) {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format(
                      "Storage credential '%s' is a %s credential, so %s cannot be set on it.",
                      name,
                      existingType.apiName(),
                      otherUpdatableCredentialTypeNames(existingType)));
            }
            if (requestedType.isGcp()) {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format(
                      "Storage credential '%s' is not a %s credential, so %s cannot be set on it.",
                      name, requestedType.apiName(), requestedType.apiName()));
            }
          }

          if (updateCredential.getOwner() != null) {
            existingCredential.setOwner(
                repositories
                    .getOwnershipRepository()
                    .updateOwner(
                        session, existingCredential, updateCredential.getOwner(), beforeCommit));
          }

          // Update fields if provided
          if (ValidationUtils.isRename(name, updateCredential.getNewName())) {
            if (getCredentialDAO(session, updateCredential.getNewName()) != null) {
              throw new BaseException(
                  ErrorCode.STORAGE_CREDENTIAL_ALREADY_EXISTS,
                  "Storage credential already exists: " + updateCredential.getNewName());
            }
            existingCredential.setName(updateCredential.getNewName());
          }
          // Every part of a credential can change while external locations use it, but not its
          // type: an s3_compatible_access_key credential's locations carry the storage's
          // endpoint, and other credentials' locations must not.
          if (updateCredential.getAwsIamRole() != null) {
            validateTypeKeptWhileUsed(session, existingCredential, CredentialType.AWS_IAM_ROLE);
            existingCredential.setAwsIamRole(updateCredential.getAwsIamRole());
          } else if (updateCredential.getS3CompatibleAccessKey() != null) {
            validateTypeKeptWhileUsed(session, existingCredential, CredentialType.S3_COMPATIBLE);
            existingCredential.setS3CompatibleAccessKey(
                updateCredential.getS3CompatibleAccessKey(), secretStore);
          } else if (updateCredential.getGcpServiceAccountKey() != null) {
            existingCredential.setGcpServiceAccountKey(
                updateCredential.getGcpServiceAccountKey(), secretStore);
          } else if (updateCredential.getGcpServiceAccount() != null) {
            validateGcpServiceAccountEmailUnique(
                session, normalizedGcpEmail, Optional.of(existingCredential.getId()));
            existingCredential.setGcpServiceAccount(updateCredential.getGcpServiceAccount());
          }
          if (updateCredential.getComment() != null) {
            existingCredential.setComment(updateCredential.getComment());
          }
          existingCredential.setUpdatedAt(new Date());
          existingCredential.setUpdatedBy(callerId);

          session.merge(existingCredential);
          LOGGER.info("Updated storage credential: {}", name);
          return existingCredential.toCredentialInfo(
              getAwsS3MasterRoleArn(), getCachedGcpMasterServiceAccountEmail());
        },
        "Failed to update storage credential",
        /* readOnly= */ false,
        // Reads after the row lock see what was committed while it waited (see
        // RepositoryUtils#getForUpdateByName).
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  public UUID deleteCredential(String name, boolean force) {
    LOGGER.debug("Deleting storage credential {}", name);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          // Locked, as location changes lock it, so a location added meanwhile is seen below.
          CredentialDAO existingCredential = getCredentialDAOForUpdate(session, name);
          if (existingCredential == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "Credential not found: " + name);
          }
          if (!force) {
            // Check if it's still used by any external location.
            ExternalLocationDAO externalLocationDAO =
                getExternalLocationDAOUsingCredential(session, existingCredential.getId());
            if (externalLocationDAO != null) {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "Credential still used by external location '"
                      + externalLocationDAO.getName()
                      + "'");
            }
          }
          session.remove(existingCredential);
          LOGGER.info("Deleted credential: {}", name);
          return existingCredential.getId();
        },
        "Failed to delete credential",
        /* readOnly= */ false,
        // Reads after the row lock see what was committed while it waited (see
        // RepositoryUtils#getForUpdateByName).
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Encrypts again with the current key every stored secret encrypted with a previous {@code
   * server.credential-encryption-key}, so the previous key can then be removed. A secret that does
   * not read is left as it is, for {@link #findUnreadableSecrets} to report.
   *
   * <p>A row lock that is not acquired within two seconds, whatever the database's own lock
   * timeout, such as while another server re-encrypts the same rows, retries the whole transaction,
   * as does a deadlock. If the lock is still not acquired after three attempts, the secrets stay as
   * they are, readable with the previous key, and a warning says so; a later start re-encrypts
   * them.
   *
   * @return how many secrets were encrypted again
   * @throws BaseException if a secret cannot be stored again, which fails the startup and rolls
   *     back every secret this call re-encrypted, so the previous key is not dropped while a value
   *     needs it
   */
  public int reencryptOutdatedSecrets() {
    for (int attempt = 1; ; attempt++) {
      try {
        return reencryptOutdatedSecretsOnce();
      } catch (BaseException e) {
        if (e.getErrorCode() != ErrorCode.UNAVAILABLE) {
          throw e;
        }
        if (attempt == REENCRYPT_ATTEMPTS) {
          LOGGER.warn(
              "Could not lock the stored credential values to re-encrypt them after {} attempts;"
                  + " those stored with a previous key stay as they are until the next start, so"
                  + " keep {}",
              REENCRYPT_ATTEMPTS,
              ServerProperties.Property.CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS.getKey(),
              e);
          return 0;
        }
        LOGGER.warn(
            "Could not lock the stored credential values to re-encrypt them; retrying ({} of {})",
            attempt,
            REENCRYPT_ATTEMPTS);
      }
    }
  }

  private int reencryptOutdatedSecretsOnce() {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            RepositoryUtils.withLockTimeout(
                session, REENCRYPT_LOCK_TIMEOUT_SECONDS, () -> reencryptOutdatedSecrets(session)),
        "Failed to re-encrypt stored credential values",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  private int reencryptOutdatedSecrets(Session session) {
    int count = 0;
    for (CredentialDAO listed : listSecretCredentials(session)) {
      if (!hasOutdatedSecret(listed)) {
        continue;
      }
      // Under the row lock, so a secret another server just updated is not overwritten.
      CredentialDAO dao =
          RepositoryUtils.getForUpdate(session, CredentialDAO.class, listed.getId());
      if (dao == null || !hasOutdatedSecret(dao)) {
        continue;
      }
      String secret;
      try {
        secret = dao.getSecret(secretStore);
      } catch (RuntimeException e) {
        // Does not decrypt: findUnreadableSecrets reports it.
        continue;
      }
      // A failure to store it again fails the startup, so the previous key is not dropped
      // while a value still needs it.
      dao.storeSecret(secret, secretStore);
      count++;
    }
    return count;
  }

  /**
   * Reads the stored secret of every credential that has one, so that a missing {@code
   * server.credential-encryption-key}, or a key a secret needs that is not among the current and
   * previous keys, shows at startup rather than on the first request.
   *
   * @return the name of each credential whose secret cannot be read, with the failure
   */
  public Map<String, RuntimeException> findUnreadableSecrets() {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          Map<String, RuntimeException> unreadable = new TreeMap<>();
          for (CredentialDAO dao : listSecretCredentials(session)) {
            try {
              dao.getSecret(secretStore);
            } catch (RuntimeException e) {
              unreadable.put(dao.getName(), e);
            }
          }
          return unreadable;
        },
        "Failed to read stored credential values",
        /* readOnly= */ true);
  }

  /** False for a credential that does not read, which {@link #findUnreadableSecrets} reports. */
  private boolean hasOutdatedSecret(CredentialDAO dao) {
    try {
      return dao.hasOutdatedSecret(secretStore);
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** The credentials that hold a stored secret. */
  private static List<CredentialDAO> listSecretCredentials(Session session) {
    return session
        // In id order, so servers starting together lock the rows in the same order.
        .createQuery(
            "FROM CredentialDAO WHERE credentialType IN :types ORDER BY id", CredentialDAO.class)
        .setParameterList("types", CredentialDAO.CredentialType.withStoredSecret())
        .list();
  }

  protected ExternalLocationDAO getExternalLocationDAOUsingCredential(
      Session session, UUID credentialId) {
    Query<ExternalLocationDAO> query =
        session.createQuery(
            "FROM ExternalLocationDAO WHERE credentialId = :value", ExternalLocationDAO.class);
    query.setParameter("value", credentialId);
    query.setMaxResults(1);
    return query.uniqueResult();
  }

  /**
   * Rejects changing the type of a credential that an external location uses, since a location with
   * a credential has an endpoint exactly when that credential is {@code s3_compatible_access_key}.
   */
  private void validateTypeKeptWhileUsed(
      Session session, CredentialDAO credentialDAO, CredentialType newType) {
    // The message leaves the location out: managing a credential does not grant reading the
    // locations that use it.
    ValidationUtils.checkArgument(
        credentialDAO.getCredentialType() == newType
            || getExternalLocationDAOUsingCredential(session, credentialDAO.getId()) == null,
        "Cannot change the type of credential '%s' while an external location uses it.",
        credentialDAO.getName());
  }

  private Optional<String> getAwsS3MasterRoleArn() {
    return Optional.ofNullable(serverProperties.get(ServerProperties.Property.AWS_MASTER_ROLE_ARN));
  }

  /**
   * Locks the metastore row until the transaction ends so concurrent {@code gcp_service_account}
   * creates and email updates serialize their uniqueness checks and see committed rows.
   */
  private void lockGcpServiceAccountEmails(Session session) {
    if (repositories.getMetastoreRepository().getMetastoreDAOForUpdate(session) == null) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          "No metastore found. Please check if the server is initialized properly.");
    }
  }

  private static final List<CredentialType> UPDATABLE_CREDENTIAL_TYPES =
      List.of(
          CredentialType.AWS_IAM_ROLE,
          CredentialType.S3_COMPATIBLE,
          CredentialType.GCP_SERVICE_ACCOUNT_KEY,
          CredentialType.GCP_SERVICE_ACCOUNT);

  private static CredentialType requestedCredentialType(UpdateCredentialRequest request) {
    if (request.getAwsIamRole() != null) {
      return CredentialType.AWS_IAM_ROLE;
    }
    if (request.getS3CompatibleAccessKey() != null) {
      return CredentialType.S3_COMPATIBLE;
    }
    if (request.getGcpServiceAccountKey() != null) {
      return CredentialType.GCP_SERVICE_ACCOUNT_KEY;
    }
    if (request.getGcpServiceAccount() != null) {
      return CredentialType.GCP_SERVICE_ACCOUNT;
    }
    return null;
  }

  private static String otherUpdatableCredentialTypeNames(CredentialType excluded) {
    List<String> names =
        UPDATABLE_CREDENTIAL_TYPES.stream()
            .filter(type -> type != excluded)
            .map(CredentialType::apiName)
            .toList();
    if (names.size() <= 1) {
      return String.join("", names);
    }
    return String.join(", ", names.subList(0, names.size() - 1))
        + " and "
        + names.get(names.size() - 1);
  }

  /**
   * Enforces that at most one {@code gcp_service_account} credential in the metastore references
   * {@code normalizedEmail}. Only {@code gcp_service_account} rows are checked so administrators
   * can migrate an existing {@code gcp_service_account_key} credential to {@code
   * gcp_service_account} for the same service account before deleting the key credential.
   */
  private static void validateGcpServiceAccountEmailUnique(
      Session session, String normalizedEmail, Optional<UUID> excludeCredentialId) {
    List<CredentialDAO> existing =
        session
            .createQuery("FROM CredentialDAO WHERE credentialType = :type", CredentialDAO.class)
            .setParameter("type", CredentialType.GCP_SERVICE_ACCOUNT)
            .list();
    for (CredentialDAO dao : existing) {
      if (excludeCredentialId.isPresent() && excludeCredentialId.get().equals(dao.getId())) {
        continue;
      }
      String storedEmail = dao.getGcpServiceAccountResponse().getServiceAccountEmail();
      if (storedEmail != null && storedEmail.equalsIgnoreCase(normalizedEmail)) {
        // Leave the other credential's name out: creating or updating a credential does not grant
        // reading other credentials.
        throw new BaseException(
            ErrorCode.ALREADY_EXISTS,
            String.format(
                "A gcp_service_account credential with service_account_email '%s' already exists.",
                normalizedEmail));
      }
    }
  }

  /**
   * Checks that the server has usable Google Cloud Application Default Credentials and resolves its
   * service account email if available. Called outside any database transaction during credential
   * creation so credential discovery or metadata calls never hold a DB connection.
   *
   * <p>Trust model: Unity Catalog enforces uniqueness on {@code service_account_email} across
   * {@code gcp_service_account} credentials, and relies on {@code CREATE_STORAGE_CREDENTIAL} /
   * {@code MANAGE} authorization plus GCP-side {@code roles/iam.serviceAccountTokenCreator} grants
   * to control which target service accounts can be impersonated.
   */
  private Optional<String> checkAndResolveGcpMasterServiceAccountEmail() {
    GoogleCredentials defaultCredentials;
    try {
      defaultCredentials = gcpDefaultCredentials.load();
    } catch (IOException | RuntimeException e) {
      if (GcpApplicationDefaultCredentials.isMissingConfiguration(e)) {
        LOGGER.warn(
            "Cannot create gcp_service_account credential: Google Cloud Application Default"
                + " Credentials are not available.",
            e);
        throw new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Cannot create gcp_service_account credential: the server has no usable Google Cloud"
                + " Application Default Credentials. Configure Application Default Credentials on"
                + " the server (for example, GKE Workload Identity or a Compute Engine service"
                + " account).",
            e);
      }
      LOGGER.warn(
          "Cannot create gcp_service_account credential: transient failure loading Google Cloud"
              + " Application Default Credentials.",
          e);
      throw new BaseException(
          ErrorCode.UNAVAILABLE,
          "Could not verify the server's Google Cloud identity. Try again.",
          e);
    }
    try {
      Optional<String> email =
          GcpApplicationDefaultCredentials.serviceAccountEmail(defaultCredentials);
      cachedGcpMasterServiceAccountEmail.set(email);
      gcpMasterEmailFailureRetryAfterNanos.set(null);
      return email;
    } catch (RuntimeException e) {
      if (isPermanentMetadataIdentityFailure(e)) {
        LOGGER.warn(
            "Cannot create gcp_service_account credential: Compute Engine metadata server rejected"
                + " or returned no service account.",
            e);
        throw new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Cannot create gcp_service_account credential: the server's Compute Engine instance has"
                + " no usable service account. Configure a service account on the server.",
            e);
      }
      LOGGER.warn(
          "Cannot create gcp_service_account credential: failed to resolve server service account"
              + " email.",
          e);
      throw new BaseException(
          ErrorCode.UNAVAILABLE,
          "Could not verify the server's Google Cloud identity. Try again.",
          e);
    }
  }

  private static boolean isPermanentMetadataIdentityFailure(Throwable failure) {
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < 10; depth++, cause = cause.getCause()) {
      String message = cause.getMessage();
      if (message != null
          && (message.contains("Error code 400 trying to get service accounts")
              || message.contains("Error code 401 trying to get service accounts")
              || message.contains("Error code 403 trying to get service accounts")
              || message.contains("Error code 404 trying to get service accounts"))) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns the server GCP service account email if it has already been cached in this process, or
   * empty without triggering an ADC or metadata lookup.
   */
  private Optional<String> getCachedGcpMasterServiceAccountEmail() {
    Optional<String> cached = cachedGcpMasterServiceAccountEmail.get();
    return cached != null ? cached : Optional.empty();
  }

  /**
   * Populates {@code unity_catalog_service_account_email} on any {@code gcp_service_account}
   * responses for {@code get} and {@code list} calls. When the server's service account email has
   * not been cached yet in this process (for example, after a restart or on a replica that has not
   * handled a create), resolves it lazily from Application Default Credentials and caches it for
   * the process. A failed or unresolvable lookup leaves the field {@code null} without failing the
   * read.
   */
  private void populateGcpMasterServiceAccountEmail(List<CredentialInfo> credentials) {
    boolean hasGcpServiceAccount = false;
    for (CredentialInfo info : credentials) {
      if (info.getGcpServiceAccount() != null) {
        hasGcpServiceAccount = true;
        break;
      }
    }
    if (!hasGcpServiceAccount) {
      return;
    }
    Optional<String> email = getOrResolveGcpMasterServiceAccountEmailBestEffort();
    if (email.isEmpty()) {
      return;
    }
    for (CredentialInfo info : credentials) {
      if (info.getGcpServiceAccount() != null) {
        info.getGcpServiceAccount().setUnityCatalogServiceAccountEmail(email.get());
      }
    }
  }

  private Optional<String> getOrResolveGcpMasterServiceAccountEmailBestEffort() {
    Optional<String> cached = cachedGcpMasterServiceAccountEmail.get();
    if (cached != null) {
      return cached;
    }
    Long retryAfter = gcpMasterEmailFailureRetryAfterNanos.get();
    if (retryAfter != null && retryAfter - System.nanoTime() > 0) {
      return Optional.empty();
    }
    try {
      GoogleCredentials defaultCredentials = gcpDefaultCredentials.load();
      Optional<String> resolved =
          GcpApplicationDefaultCredentials.serviceAccountEmail(defaultCredentials);
      cachedGcpMasterServiceAccountEmail.set(resolved);
      gcpMasterEmailFailureRetryAfterNanos.set(null);
      return resolved;
    } catch (IOException | RuntimeException e) {
      gcpMasterEmailFailureRetryAfterNanos.set(
          System.nanoTime() + GCP_MASTER_EMAIL_FAILURE_BACKOFF_NANOS);
      LOGGER.warn(
          "Could not resolve server Google Cloud service account email for credential response;"
              + " returning null for unity_catalog_service_account_email.",
          e);
      return Optional.empty();
    }
  }
}
