package io.unitycatalog.server.service.credential.azure;

import com.azure.core.credential.TokenCredential;
import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import com.azure.core.http.HttpClient;
import com.azure.core.util.Context;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.storage.common.sas.SasProtocol;
import com.azure.storage.file.datalake.DataLakeDirectoryClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import com.azure.storage.file.datalake.models.UserDelegationKey;
import com.azure.storage.file.datalake.sas.DataLakeServiceSasSignatureValues;
import com.azure.storage.file.datalake.sas.PathSasPermission;
import com.microsoft.aad.msal4j.AuthenticationErrorCode;
import com.microsoft.aad.msal4j.MsalClientException;
import com.microsoft.aad.msal4j.MsalServiceException;
import com.microsoft.aad.msal4j.MsalThrottlingException;
import io.netty.channel.ChannelException;
import io.netty.resolver.dns.DnsNameResolverTimeoutException;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.UnknownHostException;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertificateException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLPeerUnverifiedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Exceptions;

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
   * still take effect on each storage request. Restarting the server drops the cached key so no new
   * SAS is signed with it, while already-vended SAS tokens remain valid until they expire (up to
   * ~50 minutes). Invoking Revoke User Delegation Keys on the storage account invalidates all SAS
   * tokens immediately; because the cached key is not automatically evicted, newly vended SAS
   * tokens for that account are rejected by storage until the cache window expires or the server
   * restarts.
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

    private static final int MAX_CAUSE_CHAIN_DEPTH = 16;

    // Matches the HTTP status code embedded by MSAL's MsalServiceExceptionFactory when an Entra
    // response has an empty body or JSON without error fields and statusCode() is null.
    private static final Pattern MSAL_STATUS_CODE_PATTERN =
        Pattern.compile("status code:?\\s*(\\d{3})");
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
          () -> createTokenCredential(config, accountHost, httpClient),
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
        ADLSStorageConfig config, String accountHost, HttpClient httpClient) {
      Objects.requireNonNull(config, "config");
      Objects.requireNonNull(httpClient, "httpClient");
      if (config.getTenantId() == null
          || config.getTenantId().isBlank()
          || config.getClientId() == null
          || config.getClientId().isBlank()
          || config.getClientSecret() == null
          || config.getClientSecret().isBlank()) {
        LOGGER.warn(
            "Missing or blank Azure Entra credential configuration for account '{}'."
                + " Verify the configured tenantId, clientId, and clientSecret.",
            accountHost);
        throw new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Invalid Azure Entra credential configuration for the storage account."
                + " Verify the configured tenantId, clientId, and clientSecret.");
      }
      try {
        return new ClientSecretCredentialBuilder()
            .tenantId(config.getTenantId())
            .clientId(config.getClientId())
            .clientSecret(config.getClientSecret())
            .httpClient(httpClient)
            .build();
      } catch (RuntimeException e) {
        LOGGER.warn(
            "Failed to initialize Azure Entra credentials for account '{}' ({})."
                + " Verify the configured tenantId, clientId, and clientSecret.",
            accountHost,
            e.getClass().getSimpleName());
        throw new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Invalid Azure Entra credential configuration for the storage account."
                + " Verify the configured tenantId, clientId, and clientSecret.");
      }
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
            if (t instanceof BaseException || t instanceof Error) {
              next.completeExceptionally(t);
              throw t;
            }
            LOGGER.warn(
                "Unexpected error while processing Azure user delegation key for account '{}': {}",
                accountHost,
                t.getMessage(),
                t);
            BaseException wrapped =
                new BaseException(
                    ErrorCode.INTERNAL, "Failed to vend temporary Azure storage credentials.", t);
            next.completeExceptionally(wrapped);
            throw wrapped;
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
        if (cause instanceof Error error) {
          throw error;
        }
        // getOrFetchUserDelegationKey completes the future only with a BaseException or an Error.
        throw (BaseException) cause;
      }
    }

    private CachedUdk fetchUserDelegationKey() {
      OffsetDateTime now = clock.instant().atOffset(ZoneOffset.UTC);
      long nowEpochMs = now.toInstant().toEpochMilli();
      OffsetDateTime udkStart = now.minus(CLOCK_SKEW_BACKDATE);
      OffsetDateTime udkExpiry = now.plus(UDK_LIFETIME_FROM_NOW);
      long fetchStartNanos = System.nanoTime();
      UserDelegationKey key;
      try {
        key = serviceClient.getUserDelegationKey(udkStart, udkExpiry);
      } catch (Exception e) {
        throw mapAzureException(e, accountHost);
      }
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

    /**
     * Maps Azure SDK, Entra/MSAL authentication, storage, and transport failures to actionable
     * {@link BaseException}s without exposing secrets or sensitive credential fields to callers.
     */
    static BaseException mapAzureException(Throwable failure, String accountHost) {
      if (failure instanceof BaseException baseException) {
        return baseException;
      }

      Throwable unwrapped = unwrapException(failure);
      if (unwrapped instanceof BaseException baseException) {
        return baseException;
      }

      // Detect InterruptedException before SDK/network mappings so interrupting an SDK retry sleep
      // restores the thread's interrupt flag and returns UNAVAILABLE instead of INTERNAL.
      InterruptedException interruptedException =
          findInCauseChain(unwrapped, InterruptedException.class);
      if (interruptedException != null) {
        Thread.currentThread().interrupt();
        LOGGER.warn(
            "Interrupted while fetching Azure user delegation key for account '{}'.",
            accountHost,
            failure);
        return new BaseException(
            ErrorCode.UNAVAILABLE,
            "Interrupted while fetching Azure user delegation key.",
            unwrapped);
      }

      // Inspect MSAL exceptions before ClientAuthenticationException so transient Entra throttling
      // or 5xx outages wrapped by azure-identity still map to UNAVAILABLE instead of
      // FAILED_PRECONDITION.
      MsalServiceException msalServiceException =
          findInCauseChain(unwrapped, MsalServiceException.class);
      if (msalServiceException != null) {
        return mapMsalServiceException(msalServiceException, accountHost, unwrapped, failure);
      }

      MsalClientException msalClientException =
          findInCauseChain(unwrapped, MsalClientException.class);
      if (msalClientException != null) {
        return mapMsalClientException(msalClientException, accountHost, unwrapped, failure);
      }

      ClientAuthenticationException authException =
          findInCauseChain(unwrapped, ClientAuthenticationException.class);
      if (authException != null) {
        TransportFailure transport = classifyTransportFailure(authException);
        if (transport == TransportFailure.PERMANENT_TLS) {
          LOGGER.warn(
              "TLS handshake with Azure Entra failed while vending credentials for account '{}':"
                  + " {}",
              accountHost,
              authException.getMessage(),
              failure);
          return new BaseException(
              ErrorCode.FAILED_PRECONDITION,
              "TLS handshake with Azure Entra failed. Verify the server's trust store and proxy"
                  + " settings.",
              unwrapped);
        }
        if (transport == TransportFailure.TRANSIENT || transport == TransportFailure.UNKNOWN_HOST) {
          LOGGER.warn(
              "Transient network error during Azure Entra authentication for account '{}': {}",
              accountHost,
              authException.getMessage(),
              failure);
          return new BaseException(
              ErrorCode.UNAVAILABLE,
              "Failed to reach Azure Entra while issuing temporary storage credentials. Try again.",
              unwrapped);
        }
        LOGGER.warn(
            "Azure Entra authentication failed while vending credentials for account '{}': {}",
            accountHost,
            authException.getMessage(),
            failure);
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure authentication failed for the storage account. Verify the configured Azure"
                + " Entra credentials (tenant ID, client ID, and client secret).",
            unwrapped);
      }

      DataLakeStorageException dlException =
          findInCauseChain(unwrapped, DataLakeStorageException.class);
      if (dlException != null) {
        return mapStorageHttpError(
            dlException.getStatusCode(),
            dlException.getErrorCode(),
            accountHost,
            unwrapped,
            failure);
      }

      HttpResponseException httpException =
          findInCauseChain(unwrapped, HttpResponseException.class);
      if (httpException != null && httpException.getResponse() != null) {
        return mapStorageHttpError(
            httpException.getResponse().getStatusCode(), null, accountHost, unwrapped, failure);
      }

      return switch (classifyTransportFailure(unwrapped)) {
        case PERMANENT_TLS -> {
          LOGGER.warn(
              "TLS handshake with Azure failed while vending credentials for account '{}': {}",
              accountHost,
              unwrapped.getMessage(),
              failure);
          yield new BaseException(
              ErrorCode.FAILED_PRECONDITION,
              "TLS handshake with Azure failed. Verify the server's trust store and proxy"
                  + " settings.",
              unwrapped);
        }
        case UNKNOWN_HOST -> {
          LOGGER.warn(
              "Could not resolve Azure Storage host for account '{}': {}",
              accountHost,
              unwrapped.getMessage(),
              failure);
          yield new BaseException(
              ErrorCode.FAILED_PRECONDITION,
              "Azure storage account host could not be resolved. Verify the configured storage"
                  + " account name.",
              unwrapped);
        }
        case TRANSIENT -> {
          LOGGER.warn(
              "Transient network or timeout error while vending Azure credentials for account"
                  + " '{}': {}",
              accountHost,
              unwrapped.getMessage(),
              failure);
          yield new BaseException(
              ErrorCode.UNAVAILABLE,
              "Failed to reach Azure while issuing temporary storage credentials. Try again.",
              unwrapped);
        }
        case NONE -> {
          LOGGER.warn(
              "Unexpected error while vending Azure credentials for account '{}': {}",
              accountHost,
              unwrapped.getMessage(),
              failure);
          yield new BaseException(
              ErrorCode.INTERNAL, "Failed to vend temporary Azure storage credentials.", unwrapped);
        }
      };
    }

    private static BaseException mapMsalServiceException(
        MsalServiceException msalException,
        String accountHost,
        Throwable unwrapped,
        Throwable original) {
      Integer statusCode = extractMsalStatusCode(msalException);
      String errorCode = msalException.errorCode();
      LOGGER.warn(
          "Azure Entra authentication service error (status={}, errorCode={}) while vending"
              + " credentials for account '{}'.",
          statusCode,
          errorCode,
          accountHost,
          original);
      TransportFailure transport = classifyTransportFailure(msalException);
      if (transport == TransportFailure.PERMANENT_TLS) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "TLS handshake with Azure Entra failed. Verify the server's trust store and proxy"
                + " settings.",
            unwrapped);
      }
      if (msalException instanceof MsalThrottlingException
          || isTransientMsalErrorCode(errorCode)
          || (statusCode != null && isTransientHttpStatus(statusCode))
          || transport == TransportFailure.TRANSIENT
          || transport == TransportFailure.UNKNOWN_HOST) {
        return new BaseException(
            ErrorCode.UNAVAILABLE,
            "Azure Entra authentication is temporarily unavailable while issuing temporary"
                + " storage credentials. Try again.",
            unwrapped);
      }
      return new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "Azure authentication failed for the storage account. Verify the configured Azure Entra"
              + " credentials (tenant ID, client ID, and client secret).",
          unwrapped);
    }

    private static BaseException mapMsalClientException(
        MsalClientException msalException,
        String accountHost,
        Throwable unwrapped,
        Throwable original) {
      String errorCode = msalException.errorCode();
      LOGGER.warn(
          "Azure Entra client error (errorCode={}) while vending credentials for account '{}'.",
          errorCode,
          accountHost,
          original);
      TransportFailure transport = classifyTransportFailure(msalException);
      if (transport == TransportFailure.PERMANENT_TLS) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "TLS handshake with Azure Entra failed. Verify the server's trust store and proxy"
                + " settings.",
            unwrapped);
      }
      if (transport == TransportFailure.TRANSIENT
          || transport == TransportFailure.UNKNOWN_HOST
          || isTransientMsalErrorCode(errorCode)) {
        return new BaseException(
            ErrorCode.UNAVAILABLE,
            "Failed to reach Azure Entra while issuing temporary storage credentials. Try again.",
            unwrapped);
      }
      return new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "Azure authentication failed for the storage account. Verify the configured Azure Entra"
              + " credentials (tenant ID, client ID, and client secret).",
          unwrapped);
    }

    private static Integer extractMsalStatusCode(MsalServiceException msalException) {
      if (msalException.statusCode() != null) {
        return msalException.statusCode();
      }
      String message = msalException.getMessage();
      if (message != null) {
        Matcher matcher = MSAL_STATUS_CODE_PATTERN.matcher(message);
        if (matcher.find()) {
          return Integer.parseInt(matcher.group(1));
        }
      }
      return null;
    }

    private static BaseException mapStorageHttpError(
        int statusCode,
        String azureErrorCode,
        String accountHost,
        Throwable unwrapped,
        Throwable original) {
      LOGGER.warn(
          "Azure Storage returned HTTP {} (errorCode={}) while fetching user delegation key for"
              + " account '{}'.",
          statusCode,
          azureErrorCode,
          accountHost,
          original);
      // Match recognized Azure storage error codes before generic status-code fallbacks so e.g.
      // HTTP 403 AccountIsDisabled reports a disabled account instead of a missing RBAC role.
      if ("AccountIsDisabled".equals(azureErrorCode)) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure storage account is disabled and cannot issue user delegation SAS tokens.",
            unwrapped);
      }
      if ("HierarchicalNamespaceNotEnabled".equals(azureErrorCode)
          || "FeatureNotSupportedForAccount".equals(azureErrorCode)) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure storage account does not support user delegation SAS tokens"
                + " (verify that hierarchical namespace / ADLS Gen2 is enabled).",
            unwrapped);
      }
      if ("AccountRequiresHttps".equals(azureErrorCode)) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure storage account requires HTTPS to issue user delegation SAS tokens.",
            unwrapped);
      }
      if (statusCode == 401) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure Storage rejected authentication while issuing a user delegation key. Verify"
                + " the configured Azure Entra credentials.",
            unwrapped);
      }
      if (statusCode == 403) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure Storage denied permission to issue a user delegation key. Verify the service"
                + " principal's Storage Blob Delegator role and the storage account's network"
                + " rules.",
            unwrapped);
      }
      if (statusCode == 400) {
        // UC builds the UDK request itself, so HTTP 400 indicates a server or SDK bug.
        return new BaseException(
            ErrorCode.INTERNAL,
            "Azure Storage rejected the user delegation key request as invalid.",
            unwrapped);
      }
      if (statusCode == 404) {
        return new BaseException(
            ErrorCode.FAILED_PRECONDITION,
            "Azure storage account was not found while issuing a user delegation key.",
            unwrapped);
      }
      if (isTransientHttpStatus(statusCode)) {
        return new BaseException(
            ErrorCode.UNAVAILABLE,
            "Azure Storage is temporarily unavailable while issuing a user delegation key. Try"
                + " again.",
            unwrapped);
      }
      return new BaseException(
          ErrorCode.INTERNAL,
          "Failed to obtain Azure user delegation key from Azure Storage.",
          unwrapped);
    }

    private static Throwable unwrapException(Throwable t) {
      Throwable current = t;
      for (int depth = 0; depth < MAX_CAUSE_CHAIN_DEPTH && current != null; depth++) {
        Throwable reactorUnwrapped = Exceptions.unwrap(current);
        if (reactorUnwrapped != current) {
          current = reactorUnwrapped;
          continue;
        }
        if ((current instanceof CompletionException
                || current instanceof ExecutionException
                || current.getClass() == RuntimeException.class)
            && current.getCause() != null
            && current.getCause() != current) {
          current = current.getCause();
          continue;
        }
        break;
      }
      return current;
    }

    private static <T extends Throwable> T findInCauseChain(Throwable t, Class<T> type) {
      Throwable current = t;
      for (int depth = 0; depth < MAX_CAUSE_CHAIN_DEPTH && current != null; depth++) {
        if (type.isInstance(current)) {
          return type.cast(current);
        }
        if (current.getCause() == current) {
          break;
        }
        current = current.getCause();
      }
      return null;
    }

    private enum TransportFailure {
      PERMANENT_TLS,
      UNKNOWN_HOST,
      TRANSIENT,
      NONE
    }

    private static boolean isTransientHttpStatus(int statusCode) {
      return statusCode == 408 || statusCode == 429 || statusCode >= 500;
    }

    private static boolean isTransientMsalErrorCode(String errorCode) {
      return AuthenticationErrorCode.THROTTLED_REQUEST.equalsIgnoreCase(errorCode)
          || AuthenticationErrorCode.HTTP_TIMEOUT.equalsIgnoreCase(errorCode)
          || AuthenticationErrorCode.INVALID_JSON.equalsIgnoreCase(errorCode)
          || "temporarily_unavailable".equalsIgnoreCase(errorCode)
          || "server_error".equalsIgnoreCase(errorCode);
    }

    private static boolean isTransientDnsFailure(UnknownHostException unknownHost) {
      if (findInCauseChain(unknownHost, DnsNameResolverTimeoutException.class) != null
          || findInCauseChain(unknownHost, TimeoutException.class) != null) {
        return true;
      }
      String message = unknownHost.getMessage();
      if (message == null) {
        return false;
      }
      String lower = message.toLowerCase(Locale.ROOT);
      return lower.contains("temporary failure in name resolution") || lower.contains("timed out");
    }

    private static TransportFailure classifyTransportFailure(Throwable t) {
      if (findPermanentTlsFailure(t) != null) {
        return TransportFailure.PERMANENT_TLS;
      }
      UnknownHostException unknownHost = findInCauseChain(t, UnknownHostException.class);
      if (unknownHost != null) {
        return isTransientDnsFailure(unknownHost)
            ? TransportFailure.TRANSIENT
            : TransportFailure.UNKNOWN_HOST;
      }
      return isTransientNetworkFailure(t) ? TransportFailure.TRANSIENT : TransportFailure.NONE;
    }

    private static Throwable findPermanentTlsFailure(Throwable t) {
      SSLPeerUnverifiedException peerUnverified =
          findInCauseChain(t, SSLPeerUnverifiedException.class);
      if (peerUnverified != null) {
        return peerUnverified;
      }
      CertificateException certException = findInCauseChain(t, CertificateException.class);
      if (certException != null) {
        return certException;
      }
      return findInCauseChain(t, CertPathBuilderException.class);
    }

    private static boolean isTransientNetworkFailure(Throwable t) {
      Throwable current = t;
      for (int depth = 0; depth < MAX_CAUSE_CHAIN_DEPTH && current != null; depth++) {
        if (current instanceof IOException
            || current instanceof UncheckedIOException
            || current instanceof TimeoutException
            || current instanceof ChannelException) {
          return true;
        }
        if (current.getCause() == current) {
          break;
        }
        current = current.getCause();
      }
      return false;
    }

    private record CachedUdk(UserDelegationKey key, long serveUntilEpochMs) {}
  }
}
