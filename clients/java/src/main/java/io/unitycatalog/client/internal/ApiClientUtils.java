package io.unitycatalog.client.internal;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiClientBuilder;
import io.unitycatalog.client.auth.TokenProvider;
import io.unitycatalog.client.retry.RetryPolicy;
import java.net.URI;
import java.net.http.HttpClient;
import java.util.Map;

public final class ApiClientUtils {

  private ApiClientUtils() {}

  public static ApiClient create(
      URI uri,
      TokenProvider tokenProvider,
      RetryPolicy retryPolicy,
      Map<String, String> appVersions) {
    Preconditions.checkNotNull(appVersions, "appVersions cannot be null");
    ApiClientBuilder builder =
        ApiClientBuilder.create().uri(uri).tokenProvider(tokenProvider).retryPolicy(retryPolicy);
    appVersions.forEach(builder::addAppVersion);
    return builder.build();
  }

  /**
   * Returns the HTTP client builder for a client of {@code uri}. Over https it keeps the JDK
   * default, which negotiates HTTP/2 if the server offers it. Otherwise it pins HTTP/1.1: on plain
   * http the JDK client would try the h2c upgrade, which can corrupt large responses.
   *
   * @param uri the server URI
   * @return a new builder with the HTTP version for the scheme of {@code uri}
   */
  public static HttpClient.Builder httpClientBuilder(URI uri) {
    HttpClient.Builder builder = HttpClient.newBuilder();
    return "https".equalsIgnoreCase(uri.getScheme())
        ? builder
        : builder.version(HttpClient.Version.HTTP_1_1);
  }
}
