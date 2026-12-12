package io.unitycatalog.server.service.credential.azure;

import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.util.Context;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.storage.common.sas.SasProtocol;
import com.azure.storage.file.datalake.DataLakeDirectoryClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.UserDelegationKey;
import com.azure.storage.file.datalake.sas.DataLakeServiceSasSignatureValues;
import com.azure.storage.file.datalake.sas.PathSasPermission;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Generates temporary Azure storage credentials for a {@link CredentialContext}. */
public interface AzureCredentialGenerator {
  AzureCredential generate(CredentialContext ctx);

  /** Test-only generator returning a static placeholder token from {@link ADLSStorageConfig}. */
  class StaticAzureCredentialGenerator implements AzureCredentialGenerator {
    private final ADLSStorageConfig config;

    public StaticAzureCredentialGenerator(ADLSStorageConfig config) {
      this.config = config;
    }

    @Override
    public AzureCredential generate(CredentialContext ctx) {
      String sasToken =
          String.format(
              "%s/%s/%s", config.getTenantId(), config.getClientId(), config.getClientSecret());
      return AzureCredential.builder()
          .sasToken(sasToken)
          .expirationTimeInEpochMillis(253370790000000L)
          .build();
    }
  }

  /**
   * Generates directory-scoped Azure Data Lake Storage Gen2 User Delegation SAS tokens for a single
   * storage account host.
   *
   * <p>Each SAS is signed for {@code [now - 10m, min(now + 50m, key.signedExpiry)]} (at most a
   * 60-minute signed interval), which complies with Azure storage accounts configured with a 1-hour
   * SAS expiration policy in block mode while providing up to 50 minutes of usable lifetime from
   * issuance.
   */
  class DatalakeCredentialGenerator implements AzureCredentialGenerator {
    private static final Logger LOGGER = LoggerFactory.getLogger(DatalakeCredentialGenerator.class);

    /** Backdate start times to tolerate clock skew between Unity Catalog and Azure Storage. */
    static final Duration CLOCK_SKEW_BACKDATE = Duration.ofMinutes(10);

    /**
     * Total signed interval ({@code se - st}) of each vended User Delegation SAS. With {@link
     * #CLOCK_SKEW_BACKDATE} of 10 minutes, the signed window is {@code [now - 10m, now + 50m]},
     * keeping the signed interval at 60 minutes so accounts with a 1-hour SAS expiration policy in
     * block mode accept the token.
     */
    static final Duration SAS_DURATION = Duration.ofHours(1);

    private final String accountHost;
    private final Clock clock;
    private final DataLakeServiceClient serviceClient;

    /**
     * Creates a generator for {@code accountHost} sharing {@code httpClient} and using {@code
     * clock} for timestamps.
     */
    DatalakeCredentialGenerator(
        ADLSStorageConfig config, String accountHost, HttpClient httpClient, Clock clock) {
      this(
          accountHost,
          clock,
          () -> createTokenCredential(config, httpClient),
          (account, cred) ->
              new DataLakeServiceClientBuilder()
                  .httpClient(Objects.requireNonNull(httpClient, "httpClient"))
                  .endpoint("https://" + account)
                  .credential(cred)
                  .buildClient());
    }

    /** Test constructor allowing deterministic injection of clients, credentials, and clock. */
    DatalakeCredentialGenerator(
        String accountHost,
        Clock clock,
        Supplier<TokenCredential> credentialSupplier,
        BiFunction<String, TokenCredential, DataLakeServiceClient> serviceClientFactory) {
      this.accountHost = Objects.requireNonNull(accountHost, "accountHost");
      this.clock = Objects.requireNonNull(clock, "clock");
      Objects.requireNonNull(credentialSupplier, "credentialSupplier");
      Objects.requireNonNull(serviceClientFactory, "serviceClientFactory");
      TokenCredential credential = Objects.requireNonNull(credentialSupplier.get(), "credential");
      this.serviceClient =
          Objects.requireNonNull(
              serviceClientFactory.apply(this.accountHost, credential), "serviceClient");
    }

    @Override
    public AzureCredential generate(CredentialContext ctx) {
      ValidationUtils.checkNotNull(ctx, "CredentialContext must not be null.");
      List<NormalizedURL> locations = ctx.getLocations();
      ValidationUtils.checkArgument(
          locations != null && locations.size() == 1,
          "Azure credential vending supports exactly one location, got %d.",
          locations == null ? 0 : locations.size());

      ADLSLocationUtils.ADLSLocationParts locationParts =
          ADLSLocationUtils.parseDatalakeLocation(locations.get(0));
      ValidationUtils.checkArgument(
          accountHost.equals(locationParts.canonicalAccount()),
          "Generator for account '%s' cannot sign location for account '%s'.",
          accountHost,
          locationParts.canonicalAccount());
      PathSasPermission perms = resolvePrivileges(ctx.getPrivileges());

      OffsetDateTime now = clock.instant().atOffset(ZoneOffset.UTC);
      OffsetDateTime sasStart = now.minus(CLOCK_SKEW_BACKDATE);
      OffsetDateTime sasExpiry = sasStart.plus(SAS_DURATION);

      UserDelegationKey key = serviceClient.getUserDelegationKey(sasStart, sasExpiry);
      if (key == null) {
        LOGGER.warn(
            "Azure Storage returned a null user delegation key for account '{}'.", accountHost);
        throw new BaseException(
            ErrorCode.INTERNAL, "Azure Storage returned an empty user delegation key.");
      }
      validateKeyNotExpired(key, accountHost, now);

      if (key.getSignedExpiry() != null
          && key.getSignedExpiry().toInstant().isBefore(sasExpiry.toInstant())) {
        sasExpiry = key.getSignedExpiry().withOffsetSameInstant(ZoneOffset.UTC);
      }

      DataLakeServiceSasSignatureValues sasSignatureValues =
          new DataLakeServiceSasSignatureValues(sasExpiry, perms).setStartTime(sasStart);
      if ("abfss".equals(locationParts.scheme())) {
        sasSignatureValues.setProtocol(SasProtocol.HTTPS_ONLY);
      }

      // Strip leading and trailing slashes so directory depth (sdd) matches the canonical path;
      // Hadoop ABFS also strips trailing slashes on some operations.
      String rawPath = locationParts.path();
      String path = rawPath == null ? "" : rawPath.replaceAll("^/+|/+$", "");

      DataLakeDirectoryClient directoryClient =
          serviceClient.getFileSystemClient(locationParts.container()).getDirectoryClient(path);
      // Pass the canonical account name explicitly: the 2-arg overload infers the account name
      // from the endpoint URL and throws NPE when the account name contains "blob".
      String sasToken =
          directoryClient.generateUserDelegationSas(
              sasSignatureValues, key, locationParts.canonicalAccountName(), Context.NONE);

      return AzureCredential.builder()
          .sasToken(sasToken)
          .expirationTimeInEpochMillis(sasExpiry.toInstant().toEpochMilli())
          .build();
    }

    private static TokenCredential createTokenCredential(
        ADLSStorageConfig config, HttpClient httpClient) {
      Objects.requireNonNull(config, "config");
      Objects.requireNonNull(httpClient, "httpClient");
      return new ClientSecretCredentialBuilder()
          .tenantId(config.getTenantId())
          .clientId(config.getClientId())
          .clientSecret(config.getClientSecret())
          .httpClient(httpClient)
          .build();
    }

    private static void validateKeyNotExpired(
        UserDelegationKey key, String accountHost, OffsetDateTime now) {
      if (key.getSignedExpiry() == null) {
        return;
      }
      Instant keyExpiry = key.getSignedExpiry().toInstant();
      if (!keyExpiry.isAfter(now.toInstant())
          || (key.getSignedStart() != null
              && !keyExpiry.isAfter(key.getSignedStart().toInstant()))) {
        LOGGER.warn(
            "Azure Storage returned an expired user delegation key for account '{}'"
                + " (signedStart={}, signedExpiry={}, now={}).",
            accountHost,
            key.getSignedStart(),
            key.getSignedExpiry(),
            now);
        throw new BaseException(
            ErrorCode.INTERNAL, "Azure Storage returned an expired user delegation key.");
      }
    }

    /**
     * Maps Unity Catalog privileges to least-privilege Azure ADLS Gen2 {@link PathSasPermission}s.
     *
     * <ul>
     *   <li>{@code SELECT} (read-only): Read ({@code r}) and List ({@code l}) &rarr; {@code rl}.
     *       Read already covers {@code getFileStatus} and path metadata queries.
     *   <li>{@code UPDATE} (read-write): Read ({@code r}), Create ({@code c}), Write ({@code w}),
     *       Delete ({@code d}), List ({@code l}), and Move ({@code m}) &rarr; {@code rcwdlm}.
     * </ul>
     *
     * <p>The following permissions are intentionally omitted:
     *
     * <ul>
     *   <li>Execute ({@code e}): on Hierarchical Namespace accounts, Execute permits changing POSIX
     *       ACLs, permissions, and owning groups when the signing principal owns the path.
     *   <li>Add ({@code a}): applies only to Blob Storage append blobs; ADLS Gen2 DFS append and
     *       flush operations use Write ({@code w}).
     *   <li>Manage Ownership ({@code o}) and Manage Access Control ({@code p}): ACL and ownership
     *       mutations are out of scope for table and volume data access.
     * </ul>
     */
    static PathSasPermission resolvePrivileges(Set<CredentialContext.Privilege> privileges) {
      ValidationUtils.checkArgument(
          privileges != null && !privileges.isEmpty(),
          "Azure credential vending requires at least one privilege.");
      PathSasPermission result = new PathSasPermission();
      if (privileges.contains(CredentialContext.Privilege.UPDATE)) {
        result
            .setReadPermission(true)
            .setCreatePermission(true)
            .setWritePermission(true)
            .setDeletePermission(true)
            .setListPermission(true)
            .setMovePermission(true);
      } else if (privileges.contains(CredentialContext.Privilege.SELECT)) {
        result.setReadPermission(true).setListPermission(true);
      } else {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT, "Unsupported privileges for Azure credential vending.");
      }
      return result;
    }
  }
}
