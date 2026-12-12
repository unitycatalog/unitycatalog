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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
   *
   * <p>Caches the account's {@link UserDelegationKey} for a 2-hour validity window ({@code [now -
   * 10m, now + 110m]}) in a single atomic future slot so concurrent cache misses share one Azure
   * request and failed fetches are cleared immediately for retry. This cache exists alongside
   * {@link io.unitycatalog.server.service.credential.CachingCloudCredentialVendor} because the
   * outer cache is keyed per path/table and privilege set, whereas one User Delegation Key signs
   * SAS tokens for all paths and tables in the same storage account.
   *
   * <p>Cached keys are refreshed once within 60 minutes of expiry (50-minute usable SAS lifetime +
   * 10-minute safety margin) so every SAS signed with a cached key expires at least 10 minutes
   * before the key itself. A key that already expires within the refresh margin is used for the
   * current request but not kept in the cache. Because a cached key can keep signing for up to 50
   * minutes and a SAS signed at the end of that window stays valid for another ~50 minutes,
   * removing the service principal's right to request keys (such as removing the {@code Storage
   * Blob Delegator} role, rotating {@code clientSecret}, or disabling the app) can allow vended
   * access to continue for up to ~100 minutes. Changes to the service principal's data-plane roles
   * still take effect on each storage request, and invoking Revoke User Delegation Keys on the
   * storage account or restarting the server stops access immediately.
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

    /** Safety buffer between a vended SAS's expiry and the cached UDK's expiry. */
    static final Duration UDK_SAFETY_MARGIN = Duration.ofMinutes(10);

    /** Target time a freshly fetched UDK remains reusable in cache before refresh. */
    static final Duration UDK_CACHE_WINDOW = Duration.ofMinutes(50);

    /**
     * A cached UDK is served only while at least this much time remains before its expiry (usable
     * SAS lifetime from {@code now} plus {@link #UDK_SAFETY_MARGIN}, i.e. 50m + 10m = 60m),
     * ensuring every SAS signed with a cached key expires at least {@link #UDK_SAFETY_MARGIN}
     * before the key itself.
     */
    static final Duration UDK_REFRESH_MARGIN =
        SAS_DURATION.minus(CLOCK_SKEW_BACKDATE).plus(UDK_SAFETY_MARGIN);

    /**
     * Future lifetime requested for a User Delegation Key from {@code now} ({@link
     * #UDK_CACHE_WINDOW} + {@link #UDK_REFRESH_MARGIN} = 110 minutes). Combined with {@link
     * #CLOCK_SKEW_BACKDATE}, the total requested UDK window is 2 hours ({@code [now - 10m, now +
     * 110m]}).
     */
    static final Duration UDK_LIFETIME_FROM_NOW = UDK_CACHE_WINDOW.plus(UDK_REFRESH_MARGIN);

    private final String accountHost;
    private final Clock clock;
    private final DataLakeServiceClient serviceClient;
    private final AtomicReference<CompletableFuture<CachedUdk>> cachedUdk = new AtomicReference<>();

    /**
     * Creates a generator for {@code accountHost} sharing {@code httpClient} and using {@code
     * clock} for timestamps and UDK cache expiry.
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

      UserDelegationKey key = getOrFetchUserDelegationKey();

      OffsetDateTime now = clock.instant().atOffset(ZoneOffset.UTC);
      validateKeyNotExpired(key, accountHost, now);

      OffsetDateTime sasStart = now.minus(CLOCK_SKEW_BACKDATE);
      OffsetDateTime sasExpiry = sasStart.plus(SAS_DURATION);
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

    private UserDelegationKey getOrFetchUserDelegationKey() {
      while (true) {
        CompletableFuture<CachedUdk> current = cachedUdk.get();
        if (current != null) {
          if (!current.isDone()) {
            return awaitUdkFuture(current).key();
          }
          if (!current.isCompletedExceptionally()) {
            CachedUdk entry = awaitUdkFuture(current);
            if (clock.millis() < entry.serveUntilEpochMs()) {
              return entry.key();
            }
          }
        }
        CompletableFuture<CachedUdk> next = new CompletableFuture<>();
        if (cachedUdk.compareAndSet(current, next)) {
          try {
            CachedUdk fetched = fetchUserDelegationKey();
            if (clock.millis() >= fetched.serveUntilEpochMs()) {
              // Short-lived key: usable for this request (and any concurrent waiters sharing
              // `next`), but clear the slot immediately so subsequent calls fetch a fresh key.
              cachedUdk.compareAndSet(next, null);
            }
            next.complete(fetched);
            return fetched.key();
          } catch (Throwable t) {
            cachedUdk.compareAndSet(next, null);
            next.completeExceptionally(t);
            throw t;
          }
        }
      }
    }

    /** Visible for testing: returns the cached or currently in-flight UDK future. */
    CompletableFuture<?> cachedOrInFlightUdkFuture() {
      return cachedUdk.get();
    }

    private static CachedUdk awaitUdkFuture(CompletableFuture<CachedUdk> future) {
      try {
        return future.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new BaseException(
            ErrorCode.UNAVAILABLE, "Interrupted while waiting for Azure user delegation key.", e);
      } catch (ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof RuntimeException runtimeException) {
          throw runtimeException;
        }
        if (cause instanceof Error error) {
          throw error;
        }
        throw new BaseException(
            ErrorCode.INTERNAL,
            "Failed to obtain Azure user delegation key.",
            cause != null ? cause : e);
      }
    }

    private CachedUdk fetchUserDelegationKey() {
      OffsetDateTime now = clock.instant().atOffset(ZoneOffset.UTC);
      long nowEpochMs = now.toInstant().toEpochMilli();
      OffsetDateTime udkStart = now.minus(CLOCK_SKEW_BACKDATE);
      OffsetDateTime udkExpiry = now.plus(UDK_LIFETIME_FROM_NOW);
      long fetchStartNanos = System.nanoTime();
      UserDelegationKey key = serviceClient.getUserDelegationKey(udkStart, udkExpiry);
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - fetchStartNanos);
      LOGGER.debug(
          "Fetched Azure user delegation key for account '{}' in {} ms.", accountHost, elapsedMs);

      if (key == null) {
        LOGGER.warn(
            "Azure Storage returned a null user delegation key for account '{}'.", accountHost);
        throw new BaseException(
            ErrorCode.INTERNAL, "Azure Storage returned an empty user delegation key.");
      }

      validateKeyNotExpired(key, accountHost, now);

      Instant effectiveExpiry = udkExpiry.toInstant();
      if (key.getSignedExpiry() != null
          && key.getSignedExpiry().toInstant().isBefore(effectiveExpiry)) {
        effectiveExpiry = key.getSignedExpiry().toInstant();
      }
      long serveUntilEpochMs = effectiveExpiry.minus(UDK_REFRESH_MARGIN).toEpochMilli();
      if (serveUntilEpochMs <= nowEpochMs) {
        LOGGER.warn(
            "Fetched Azure user delegation key for account '{}' expires too soon ({}) to cache.",
            accountHost,
            effectiveExpiry);
        // Set serveUntil to nowEpochMs so getOrFetchUserDelegationKey clears the slot immediately
        // while still returning the freshly fetched key to this caller.
        return new CachedUdk(key, nowEpochMs);
      }
      return new CachedUdk(key, serveUntilEpochMs);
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

    private record CachedUdk(UserDelegationKey key, long serveUntilEpochMs) {}
  }
}
