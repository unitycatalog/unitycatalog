package io.unitycatalog.client.internal;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.retry.RetryPolicy;
import java.net.http.HttpClient;
import java.time.Duration;

/**
 * Adds retry handling on top of the generated {@link ApiClient}.
 *
 * <p>The base {@link ApiClient} comes from the OpenAPI generator and is overwritten on every regen.
 * To keep that file untouched, this subclass overrides {@link #getHttpClient()} and wraps the
 * generated {@link HttpClient} in a {@link RetryingHttpClient} configured through {@link
 * RetryPolicy} and {@link HttpRetryHandler} (which defines the retry mechanism). Adding retries at
 * the HTTP layer means every generated API surface (for example {@code TemporaryCredentialsApi},
 * {@code TablesApi}, etc.) inherits the same policy without extra wrappers.
 */
public class RetryingApiClient extends ApiClient {

  private final HttpRetryHandler retryHandler;
  private HttpClient sharedClient;
  private boolean hasCustomBuilder;

  public RetryingApiClient(RetryPolicy retryPolicy) {
    this.retryHandler = new HttpRetryHandler(retryPolicy, Clock.systemClock());
  }

  @Override
  public synchronized HttpClient getHttpClient() {
    // A caller can still mutate its own builder between calls.
    if (hasCustomBuilder) {
      return new RetryingHttpClient(super.getHttpClient(), retryHandler);
    }
    if (sharedClient == null) {
      sharedClient = new RetryingHttpClient(super.getHttpClient(), retryHandler);
    }
    return sharedClient;
  }

  @Override
  public synchronized ApiClient setHttpClientBuilder(HttpClient.Builder builder) {
    hasCustomBuilder = true;
    sharedClient = null;
    return super.setHttpClientBuilder(builder);
  }

  @Override
  public synchronized ApiClient setConnectTimeout(Duration connectTimeout) {
    super.setConnectTimeout(connectTimeout);
    sharedClient = null;
    return this;
  }
}
