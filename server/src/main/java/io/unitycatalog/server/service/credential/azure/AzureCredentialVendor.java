package io.unitycatalog.server.service.credential.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.netty.resources.ConnectionProvider;

/**
 * Vends temporary Azure Data Lake Storage Gen2 credentials using per-account configurations.
 *
 * <p>Owns a lazily initialized shared Azure {@link HttpClient} and its underlying Reactor Netty
 * {@link ConnectionProvider} so connections are pooled across accounts and released cleanly on
 * {@link #close()}.
 */
public class AzureCredentialVendor implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(AzureCredentialVendor.class);

  private static final int HTTP_MAX_CONNECTIONS = 500;
  private static final Duration HTTP_MAX_IDLE_TIME = Duration.ofSeconds(60);
  private static final Duration HTTP_CONNECT_TIMEOUT = Duration.ofSeconds(10);
  private static final Duration HTTP_IO_TIMEOUT = Duration.ofSeconds(30);
  private static final Duration CONNECTION_POOL_DISPOSE_TIMEOUT = Duration.ofSeconds(5);

  /** Shared Azure HTTP client bundled with the close hook for its underlying connection pool. */
  record SharedHttpClient(HttpClient httpClient, AutoCloseable closeable) implements AutoCloseable {
    SharedHttpClient {
      Objects.requireNonNull(httpClient, "httpClient");
    }

    @Override
    public void close() throws Exception {
      if (closeable != null) {
        closeable.close();
      }
    }
  }

  private final Map<String, ADLSStorageConfig> adlsConfigurations;
  // Built-in generators keyed by DFS account host, so all containers of one storage account share
  // one generator and service client.
  private final Map<String, AzureCredentialGenerator.DatalakeCredentialGenerator>
      datalakeGenerators = new ConcurrentHashMap<>();
  // Custom plugin and test-mode generators keyed by storageBase to preserve per-container plugin
  // scoping.
  private final Map<NormalizedURL, AzureCredentialGenerator> customGenerators =
      new ConcurrentHashMap<>();
  private final Supplier<SharedHttpClient> httpClientSupplier;
  private final Clock clock;

  // Lazily initialized under synchronized (this) only when a real DatalakeCredentialGenerator is
  // created, so servers not vending live Azure credentials allocate no Netty connection pool.
  private volatile SharedHttpClient sharedHttpClient;
  private volatile boolean isClosed;

  public AzureCredentialVendor(ServerProperties serverProperties) {
    this(serverProperties, AzureCredentialVendor::createDefaultSharedHttpClient, Clock.systemUTC());
  }

  /**
   * Package-private constructor for injecting a test HTTP client supplier and deterministic clock.
   */
  AzureCredentialVendor(
      ServerProperties serverProperties,
      Supplier<SharedHttpClient> httpClientSupplier,
      Clock clock) {
    this.adlsConfigurations = Map.copyOf(serverProperties.getAdlsConfigurations());
    this.httpClientSupplier = Objects.requireNonNull(httpClientSupplier, "httpClientSupplier");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Checks the Azure Blob Storage limits that objects at each location would hit: the blob name
   * length and the number of path segments.
   *
   * @return why the locations can't be used on Azure, or empty
   */
  public Optional<String> limitViolation(CredentialContext ctx, StorageLimits.Extent extent) {
    return StorageLimits.objectNameViolation(
            ctx.getLocations(), "Azure blob", StorageLimits.Unit.UTF16_CODE_UNITS, extent)
        .or(() -> StorageLimits.azurePathSegmentViolation(ctx.getLocations(), extent));
  }

  /**
   * Vends an Azure storage credential for {@code ctx}.
   *
   * @param ctx the validated request context specifying location and privileges
   * @return temporary Azure credential with SAS token and expiration
   * @throws BaseException with {@link ErrorCode#UNAVAILABLE} if this vendor has been closed
   */
  public AzureCredential vendAzureCredential(CredentialContext ctx) {
    checkOpen();
    ctx.getCredentialDAO()
        .ifPresent(
            c -> {
              throw new BaseException(
                  ErrorCode.UNIMPLEMENTED,
                  "Storage credential/external location for Azure is not supported yet.");
            });

    NormalizedURL storageBase = ctx.getStorageBase();
    ADLSLocationUtils.ADLSLocationParts locParts = ADLSLocationUtils.parseLocation(storageBase);
    ADLSStorageConfig config = adlsConfigurations.get(locParts.accountName());
    if (config == null) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION, "Azure storage account configuration not found.");
    }

    AzureCredentialGenerator generator;
    if (config.getCredentialGenerator() != null || config.isTestMode()) {
      generator =
          customGenerators.computeIfAbsent(storageBase, ignored -> createCustomGenerator(config));
    } else {
      // Enforce Azure Public Cloud DFS host validation before allocating the shared HTTP client
      // or looking up/caching a generator.
      ADLSLocationUtils.ADLSLocationParts datalakeParts =
          ADLSLocationUtils.parseDatalakeLocation(storageBase);
      String accountHost = datalakeParts.canonicalAccount();
      generator = datalakeGenerators.get(accountHost);
      if (generator == null) {
        generator = getOrCreateDatalakeGenerator(accountHost, config);
      }
    }
    return generator.generate(ctx);
  }

  /**
   * Closes the shared Azure HTTP connection pool if it was created and clears cached generators.
   * Callers should drain in-flight vending requests before closing. Subsequent calls to {@link
   * #vendAzureCredential} fail with {@link ErrorCode#UNAVAILABLE}.
   */
  @Override
  public void close() {
    SharedHttpClient clientToClose;
    synchronized (this) {
      isClosed = true;
      clientToClose = sharedHttpClient;
      sharedHttpClient = null;
    }
    datalakeGenerators.clear();
    customGenerators.clear();
    if (clientToClose != null) {
      try {
        clientToClose.close();
      } catch (Exception e) {
        LOGGER.warn("Failed to close shared Azure HTTP client resources.", e);
      }
    }
  }

  private void checkOpen() {
    if (isClosed) {
      throw new BaseException(ErrorCode.UNAVAILABLE, "The server is shutting down.");
    }
  }

  private static AzureCredentialGenerator createCustomGenerator(ADLSStorageConfig config) {
    if (config.getCredentialGenerator() != null) {
      try {
        return (AzureCredentialGenerator)
            Class.forName(config.getCredentialGenerator())
                .getDeclaredConstructor(ADLSStorageConfig.class)
                .newInstance(config);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
    return new AzureCredentialGenerator.StaticAzureCredentialGenerator(config);
  }

  private synchronized AzureCredentialGenerator.DatalakeCredentialGenerator
      getOrCreateDatalakeGenerator(String accountHost, ADLSStorageConfig config) {
    checkOpen();
    return datalakeGenerators.computeIfAbsent(
        accountHost,
        ignored ->
            new AzureCredentialGenerator.DatalakeCredentialGenerator(
                config, accountHost, getOrCreateSharedHttpClient().httpClient(), clock));
  }

  /** Caller must hold {@code this} monitor. */
  private SharedHttpClient getOrCreateSharedHttpClient() {
    SharedHttpClient client = sharedHttpClient;
    if (client == null) {
      client = httpClientSupplier.get();
      sharedHttpClient = client;
    }
    return client;
  }

  private static SharedHttpClient createDefaultSharedHttpClient() {
    ConnectionProvider connectionProvider =
        ConnectionProvider.builder("uc-azure-credential-vendor")
            .maxConnections(HTTP_MAX_CONNECTIONS)
            .pendingAcquireMaxCount(-1)
            .maxIdleTime(HTTP_MAX_IDLE_TIME)
            .build();
    try {
      HttpClient httpClient =
          new NettyAsyncHttpClientBuilder()
              .connectionProvider(connectionProvider)
              .connectTimeout(HTTP_CONNECT_TIMEOUT)
              .responseTimeout(HTTP_IO_TIMEOUT)
              .readTimeout(HTTP_IO_TIMEOUT)
              .writeTimeout(HTTP_IO_TIMEOUT)
              .build();
      return new SharedHttpClient(
          httpClient,
          () -> connectionProvider.disposeLater().block(CONNECTION_POOL_DISPOSE_TIMEOUT));
    } catch (RuntimeException e) {
      connectionProvider.disposeLater().block(CONNECTION_POOL_DISPOSE_TIMEOUT);
      throw e;
    }
  }
}
