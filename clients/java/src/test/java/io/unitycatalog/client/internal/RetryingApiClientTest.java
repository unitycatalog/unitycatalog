package io.unitycatalog.client.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiClientBuilder;
import io.unitycatalog.client.auth.TokenProviderUtils;
import java.net.http.HttpClient;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryingApiClientTest {
  @Test
  public void testReusesHttpClientUntilTransportSettingsChange() {
    ApiClientBuilder builder =
        ApiClientBuilder.create()
            .uri("https://catalog.example.com")
            .tokenProvider(TokenProviderUtils.create("test-token"));
    ApiClient client = builder.build();
    HttpClient original = client.getHttpClient();
    assertThat(client.getHttpClient()).isSameAs(original);
    assertThat(builder.build().getHttpClient()).isNotSameAs(original);

    assertThatThrownBy(() -> client.setConnectTimeout(Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(client.getHttpClient()).isSameAs(original);
    client.setConnectTimeout(Duration.ofSeconds(3));
    HttpClient updated = client.getHttpClient();
    assertThat(updated.connectTimeout()).contains(Duration.ofSeconds(3));
    assertThat(client.getHttpClient()).isSameAs(updated);

    HttpClient.Builder custom = HttpClient.newBuilder();
    client.setHttpClientBuilder(custom);
    assertThat(client.getHttpClient().connectTimeout()).isEmpty();
    custom.connectTimeout(Duration.ofSeconds(5));
    assertThat(client.getHttpClient().connectTimeout()).contains(Duration.ofSeconds(5));
  }
}
