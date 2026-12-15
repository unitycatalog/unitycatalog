package io.unitycatalog.hadoop.internal;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.auth.TokenProvider;
import io.unitycatalog.client.internal.ApiClientUtils;
import io.unitycatalog.client.internal.Clock;
import io.unitycatalog.client.internal.Preconditions;
import io.unitycatalog.hadoop.UCCredentialHadoopConfs;
import io.unitycatalog.hadoop.internal.auth.AwsCredential;
import io.unitycatalog.hadoop.internal.auth.CredentialCache;
import io.unitycatalog.hadoop.internal.auth.CredentialCache.RenewableCredential;
import io.unitycatalog.hadoop.internal.auth.GenericCredential;
import io.unitycatalog.hadoop.internal.auth.GenericCredentialFetcher;
import io.unitycatalog.hadoop.internal.id.CredId;
import io.unitycatalog.hadoop.internal.id.DeltaStagingTableCredId;
import io.unitycatalog.hadoop.internal.id.DeltaTableCredId;
import io.unitycatalog.hadoop.internal.id.PathCredId;
import io.unitycatalog.hadoop.internal.id.TableCredId;
import io.unitycatalog.hadoop.internal.props.CredPropsBuilder;
import io.unitycatalog.hadoop.internal.util.ClockUtil;
import io.unitycatalog.hadoop.internal.util.MapIdGenerator;
import java.net.URI;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;

/**
 * Internal utility that builds cloud-provider specific Hadoop configuration properties for Unity
 * Catalog vended credentials.
 *
 * <p><b>This is an internal class and is not part of the public API.</b> Use {@link
 * UCCredentialHadoopConfs} instead.
 */
public class CredPropsUtil {
  private CredPropsUtil() {}

  /**
   * Factory seam for {@link GenericCredentialFetcher#create(ApiClient, CredId)}, swappable from
   * tests so the fetch methods can be exercised without a real UC server. Test-only; production
   * code must not depend on the swap behavior.
   */
  @FunctionalInterface
  public interface GenericCredentialFetcherFactory {
    GenericCredentialFetcher create(ApiClient apiClient, CredId credId);
  }

  public static volatile GenericCredentialFetcherFactory genericCredFetcherFactory =
      GenericCredentialFetcher::create;

  static final CredentialCache<InitialCredKey, List<GenericCredential>> initialCredCache =
      CredentialCache.createInitialCredentialCache();

  /**
   * Fraction of the lifetime a credential had left when received that must remain for {@link
   * #initialCredCache} to hand it to another load without renewal, where it is written as fixed
   * keys that nothing refreshes. The renewal lead time is a floor.
   */
  private static final double MIN_REMAINING_LIFETIME_FRACTION = 0.5;

  // Keys used to build the credential-context id (see #credContextId).
  private static final String CRED_CONTEXT_CATALOG_URI_KEY = "catalogUri";
  private static final String CRED_CONTEXT_SCHEME_KEY = "scheme";

  /** Fetches table credentials from the UC REST API and builds Hadoop configuration properties. */
  public static Map<String, String> createTableCredProps(
      boolean renewCredEnabled,
      boolean credScopedFsEnabled,
      Configuration hadoopConf,
      String scheme,
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      String tableId,
      UCCredentialHadoopConfs.TableOperation tableOp,
      Map<String, String> appVersions)
      throws ApiException {
    return createCredProps(
        renewCredEnabled,
        credScopedFsEnabled,
        hadoopConf,
        scheme,
        apiClient,
        catalogUri,
        tokenProvider,
        appVersions,
        new TableCredId(
            credContextId(catalogUri, scheme, tokenProvider), tableId, tableOp.value()));
  }

  /**
   * Fetches Delta table credentials from the UC Delta API and builds Hadoop configuration
   * properties.
   */
  public static Map<String, String> createDeltaTableCredProps(
      boolean renewCredEnabled,
      boolean credScopedFsEnabled,
      Configuration hadoopConf,
      String scheme,
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      UCDeltaTableIdentifier identifier,
      String location,
      UCCredentialHadoopConfs.TableOperation tableOp,
      Map<String, String> appVersions)
      throws ApiException {
    return createCredProps(
        renewCredEnabled,
        credScopedFsEnabled,
        hadoopConf,
        scheme,
        apiClient,
        catalogUri,
        tokenProvider,
        appVersions,
        new DeltaTableCredId(
            credContextId(catalogUri, scheme, tokenProvider),
            identifier,
            tableOp.value(),
            location));
  }

  /**
   * Fetches Delta staging table credentials from the UC Delta API and builds Hadoop configuration
   * properties.
   */
  public static Map<String, String> createDeltaStagingTableCredProps(
      boolean renewCredEnabled,
      boolean credScopedFsEnabled,
      Configuration hadoopConf,
      String scheme,
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      String stagingTableId,
      String location,
      Map<String, String> appVersions)
      throws ApiException {
    return createCredProps(
        renewCredEnabled,
        credScopedFsEnabled,
        hadoopConf,
        scheme,
        apiClient,
        catalogUri,
        tokenProvider,
        appVersions,
        new DeltaStagingTableCredId(
            credContextId(catalogUri, scheme, tokenProvider), stagingTableId, location));
  }

  /** Fetches path credentials from the UC REST API and builds Hadoop configuration properties. */
  public static Map<String, String> createPathCredProps(
      boolean renewCredEnabled,
      boolean credScopedFsEnabled,
      Configuration hadoopConf,
      String scheme,
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      String path,
      UCCredentialHadoopConfs.PathOperation pathOp,
      Map<String, String> appVersions)
      throws ApiException {
    return createCredProps(
        renewCredEnabled,
        credScopedFsEnabled,
        hadoopConf,
        scheme,
        apiClient,
        catalogUri,
        tokenProvider,
        appVersions,
        new PathCredId(credContextId(catalogUri, scheme, tokenProvider), path, pathOp.value()));
  }

  /**
   * Fetches temporary credentials for {@code credId} and builds the cloud-provider specific Hadoop
   * configuration properties for {@code scheme}. Shared by all {@code create*CredProps} entry
   * points, which differ only in how they construct the {@link CredId}.
   */
  private static Map<String, String> createCredProps(
      boolean renewCredEnabled,
      boolean credScopedFsEnabled,
      Configuration hadoopConf,
      String scheme,
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      Map<String, String> appVersions,
      CredId credId)
      throws ApiException {
    Optional<CloudType> cloudType = CloudType.fromScheme(scheme);
    if (cloudType.isEmpty()) {
      // Unsupported scheme: skip the credential fetch entirely and return no props.
      return Collections.emptyMap();
    }
    List<GenericCredential> credentials =
        fetchGenericCredentials(
            renewCredEnabled,
            hadoopConf,
            apiClient,
            catalogUri,
            tokenProvider,
            appVersions,
            credId);
    // A table's credentials are assumed to be all with keys or all without: this connector does
    // not yet support mixing them, as it sets one S3A credentials provider for every path, while a
    // location vended only its settings (endpoint, region, path style) relies on the engine's own
    // keys.
    // TODO: support a table whose credentials mix storage, by processing each credential on its
    // own, for example with a per-bucket fs.s3a.bucket.<bucket>.aws.credentials.provider, as the
    // endpoint, region and path style already are.
    boolean anyHasKeys = credentials.stream().anyMatch(CredPropsUtil::hasKeys);
    Preconditions.checkArgument(
        !anyHasKeys || credentials.stream().allMatch(CredPropsUtil::hasKeys),
        "Unity Catalog vended an S3 endpoint without keys together with credentials with keys for"
            + " %s; such a set cannot be served",
        credId);
    CredPropsBuilder builder =
        CredPropsBuilder.forCloud(cloudType.get(), hadoopConf)
            // Its cache tells apart the storage and the engine's own keys behind an S3 endpoint
            // (FileSystemCredId), so it serves credentials without keys too.
            .credScopedFsEnabled(credScopedFsEnabled)
            .initialCredentials(credentials)
            .credId(credId);

    // Renew when a credential expires. A single key pair without a lifetime has nothing to renew,
    // so it uses fixed keys instead; credentials without keys leave the engine's own in use.
    // Several credentials with keys always take the vended provider, which picks the one covering
    // each path.
    if (renewCredEnabled
        && anyHasKeys
        && (credentials.size() > 1
            || credentials.stream().anyMatch(GenericCredential::isRenewable))) {
      builder.enableRenewCred(catalogUri, tokenProvider, credId, appVersions);
    }

    return builder.build();
  }

  /**
   * Derives a stable id for the credential context so caches only reuse a vended credential across
   * requests that would receive the same one. A vended credential is a function of the catalog
   * endpoint, storage scheme, and auth identity, so all three are folded into the hash alongside
   * the auth configs from {@code tokenProvider}.
   */
  static String credContextId(String catalogUri, String scheme, TokenProvider tokenProvider) {
    Objects.requireNonNull(catalogUri, "catalogUri is required");
    Objects.requireNonNull(scheme, "scheme is required");
    Objects.requireNonNull(tokenProvider, "tokenProvider is required");

    Map<String, String> context = new HashMap<>(tokenProvider.configs());
    context.put(CRED_CONTEXT_CATALOG_URI_KEY, catalogUri);
    context.put(CRED_CONTEXT_SCHEME_KEY, scheme);
    return MapIdGenerator.generateId(context);
  }

  private static List<GenericCredential> fetchGenericCredentials(
      boolean renewCredEnabled,
      Configuration hadoopConf,
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      Map<String, String> appVersions,
      CredId credId)
      throws ApiException {
    boolean credCacheEnabled =
        hadoopConf.getBoolean(
            UCHadoopConfConstants.UC_CREDENTIAL_CACHE_ENABLED_KEY,
            UCHadoopConfConstants.UC_CREDENTIAL_CACHE_ENABLED_DEFAULT_VALUE);
    if (!credCacheEnabled) {
      return createCredentials(apiClient, catalogUri, tokenProvider, appVersions, credId);
    }

    long renewalLeadTimeMillis =
        hadoopConf.getLong(
            UCHadoopConfConstants.UC_RENEWAL_LEAD_TIME_KEY,
            UCHadoopConfConstants.UC_RENEWAL_LEAD_TIME_DEFAULT_VALUE);

    return initialCredCache.access(
        new InitialCredKey(credId, renewCredEnabled),
        () -> {
          Clock clock = ClockUtil.resolveClock(hadoopConf);
          List<GenericCredential> credentials =
              createCredentials(apiClient, catalogUri, tokenProvider, appVersions, credId);
          long receivedAtMillis = clock.now().toEpochMilli();
          return new RenewableCredential<>(credentials) {
            @Override
            public boolean readyToRenew() {
              return credentials.stream()
                  .anyMatch(
                      c ->
                          c.readyToRenew(
                              clock,
                              renewCredEnabled
                                  ? renewalLeadTimeMillis
                                  : fixedCredLeadTimeMillis(
                                      c, receivedAtMillis, renewalLeadTimeMillis)));
            }
          };
        });
  }

  /**
   * Returns how long before its expiration a cached credential stops being reused without renewal:
   * once less than {@link #MIN_REMAINING_LIFETIME_FRACTION} of the lifetime it had left when
   * received remains, or once it is within the renewal lead time, whichever comes first.
   *
   * @param credential the cached credential
   * @param receivedAtMillis when {@code credential} was received from Unity Catalog, in epoch ms
   * @param renewalLeadTimeMillis the lead time before expiration at which credentials are renewed
   * @return the lead time to pass to {@link GenericCredential#readyToRenew}
   */
  private static long fixedCredLeadTimeMillis(
      GenericCredential credential, long receivedAtMillis, long renewalLeadTimeMillis) {
    Long expirationTimeMillis = credential.expirationTimeMillis();
    if (expirationTimeMillis == null) {
      return renewalLeadTimeMillis;
    }
    long lifetimeLeftWhenReceived = expirationTimeMillis - receivedAtMillis;
    return Math.max(
        renewalLeadTimeMillis, (long) (lifetimeLeftWhenReceived * MIN_REMAINING_LIFETIME_FRACTION));
  }

  private static List<GenericCredential> createCredentials(
      ApiClient apiClient,
      String catalogUri,
      TokenProvider tokenProvider,
      Map<String, String> appVersions,
      CredId credId)
      throws ApiException {
    ApiClient client =
        apiClient != null ? apiClient : createApiClient(catalogUri, tokenProvider, appVersions);
    return genericCredFetcherFactory.create(client, credId).createCredentials();
  }

  private static ApiClient createApiClient(
      String catalogUri, TokenProvider tokenProvider, Map<String, String> appVersions) {
    return ApiClientUtils.create(
        URI.create(catalogUri),
        tokenProvider,
        UCHadoopConfConstants.createRequestRetryPolicy(null),
        appVersions);
  }

  private static boolean hasKeys(GenericCredential credential) {
    return !(credential instanceof AwsCredential) || ((AwsCredential) credential).hasKeys();
  }

  /**
   * Key of {@link #initialCredCache}. Loads with and without renewal reuse a credential for
   * different lengths of time, so they never share one.
   */
  static final class InitialCredKey {
    private final CredId credId;
    private final boolean renewCredEnabled;

    InitialCredKey(CredId credId, boolean renewCredEnabled) {
      this.credId = credId;
      this.renewCredEnabled = renewCredEnabled;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof InitialCredKey)) {
        return false;
      }
      InitialCredKey that = (InitialCredKey) o;
      return renewCredEnabled == that.renewCredEnabled && credId.equals(that.credId);
    }

    @Override
    public int hashCode() {
      return Objects.hash(credId, renewCredEnabled);
    }
  }
}
