package io.unitycatalog.client.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.unitycatalog.client.retry.JitterDelayRetryPolicy;
import io.unitycatalog.client.retry.RetryPolicy;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentMatchers;

public class HttpRetryHandlerTest {
  private Clock.ManualClock clock;

  @BeforeEach
  public void setUp() {
    clock = (Clock.ManualClock) Clock.manualClock(Instant.now());
  }

  @AfterEach
  public void tearDown() {
    clock = null;
  }

  @Test
  public void testRetrySucceedsAfterTwoFailures() throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(5)
            .initDelayMs(100L)
            .delayMultiplier(2.0)
            .delayJitterFactor(0.0) // Disable jitter
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/test")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response503 = createMockResponse(503, "Service Unavailable");
    HttpResponse<String> response429 = createMockResponse(429, "Too Many Requests");
    HttpResponse<String> response200 = createMockResponse(200, "Success");

    // Configure mock to fail twice, then succeed
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(response503)
        .thenReturn(response429)
        .thenReturn(response200);

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    HttpResponse<String> result = handler.call(mockClient, mockRequest, bodyHandler);

    verify(mockClient, times(3))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());

    assertThat(result.statusCode()).isEqualTo(200);
    assertThat(result.body()).isEqualTo("Success");

    // Verify clock advanced for retries (2 retries)
    // First retry delay: 100ms * 2^0 = 100ms
    // Second retry delay: 100ms * 2^1 = 200ms
    // Total: 300ms
    Instant expectedTime = start.plusMillis(300);
    assertThat(clock.now()).isAfterOrEqualTo(expectedTime);
  }

  @ParameterizedTest
  @CsvSource({"429, 200", "503, 503"})
  public void testClosesOnlyDiscardedResponseStreams(int secondStatus, int finalStatus)
      throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder().maxAttempts(3).delayJitterFactor(0.0).build();
    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest request =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/test")).build();
    HttpResponse.BodyHandler<InputStream> bodyHandler = HttpResponse.BodyHandlers.ofInputStream();
    InputStream firstBody = mock(InputStream.class);
    InputStream secondBody = mock(InputStream.class);
    InputStream finalBody = mock(InputStream.class);
    HttpResponse<InputStream> firstResponse = createMockResponse(503, firstBody);
    HttpResponse<InputStream> secondResponse = createMockResponse(secondStatus, secondBody);
    HttpResponse<InputStream> finalResponse = createMockResponse(finalStatus, finalBody);

    when(mockClient.send(request, bodyHandler))
        .thenReturn(firstResponse)
        .thenReturn(secondResponse)
        .thenReturn(finalResponse);

    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    assertThat(handler.call(mockClient, request, bodyHandler)).isSameAs(finalResponse);
    verify(firstBody).close();
    verify(secondBody).close();
    verify(finalBody, never()).close();
  }

  @Test
  public void testCloseFailureDoesNotPreventRetry() throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder().maxAttempts(2).delayJitterFactor(0.0).build();
    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest request =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/test")).build();
    HttpResponse.BodyHandler<InputStream> bodyHandler = HttpResponse.BodyHandlers.ofInputStream();
    InputStream failedBody = mock(InputStream.class);
    doThrow(new IOException("close failed")).when(failedBody).close();
    HttpResponse<InputStream> failedResponse = createMockResponse(503, failedBody);
    HttpResponse<InputStream> successResponse = createMockResponse(200, mock(InputStream.class));

    when(mockClient.send(request, bodyHandler))
        .thenReturn(failedResponse)
        .thenReturn(successResponse);

    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    assertThat(handler.call(mockClient, request, bodyHandler)).isSameAs(successResponse);
    verify(failedBody).close();
  }

  @Test
  public void testRetryServerErrorAppliesJitterWithinBounds()
      throws IOException, InterruptedException {
    double jitterFactor = 0.5;
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(2)
            .initDelayMs(100L)
            .delayMultiplier(1.0)
            .delayJitterFactor(jitterFactor)
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/server-error")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response503 = createMockResponse(503, "Service Unavailable");
    HttpResponse<String> response200 = createMockResponse(200, "Recovered");

    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(response503)
        .thenReturn(response200);

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    HttpResponse<String> result = handler.call(mockClient, mockRequest, bodyHandler);

    verify(mockClient, times(2))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());

    assertThat(result.statusCode()).isEqualTo(200);
    assertThat(result.body()).isEqualTo("Recovered");

    // Verify the elapsed time is within the jitter-adjusted bounds of the base delay.
    // Calculated as: baseDelay * (1 ± jitterFactor). In this case, the base delay is 100ms and
    // the jitter factor is 0.5 so the range is [50ms, 150ms].
    long elapsedMs = Duration.between(start, clock.now()).toMillis();
    long baseDelay = 100L;
    long minDelay = (long) Math.floor(baseDelay * (1 - jitterFactor));
    long maxDelay = (long) Math.ceil(baseDelay * (1 + jitterFactor));
    assertThat(elapsedMs)
        .as("retry delay should stay within jitter-adjusted bounds")
        .isBetween(minDelay, maxDelay);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testMultiplierControlsBackoffScaling() throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(3)
            .initDelayMs(40L)
            .delayMultiplier(3.0)
            .delayJitterFactor(0.0) // Disable jitter
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/backoff")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response503 = createMockResponse(503, "Service Unavailable");
    HttpResponse<String> response502 = createMockResponse(502, "Bad Gateway");
    HttpResponse<String> response200 = createMockResponse(200, "Recovered");

    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(response503)
        .thenReturn(response502)
        .thenReturn(response200);

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    HttpResponse<String> result = handler.call(mockClient, mockRequest, bodyHandler);

    verify(mockClient, times(3))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
    assertThat(result.statusCode()).isEqualTo(200);

    // Delays: 40ms * 3^(1-1) = 40ms, then 40ms * 3^(2-1) = 120ms.
    assertThat(clock.now()).isEqualTo(start.plus(Duration.ofMillis(160)));
  }

  @Test
  public void testRetriesRecoverableException() throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(3)
            .initDelayMs(50L)
            .delayMultiplier(2.0)
            .delayJitterFactor(0.0)
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/simple")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response503 = createMockResponse(503, "Service Unavailable");
    HttpResponse<String> response200 = createMockResponse(200, "Success");

    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenThrow(new java.net.SocketTimeoutException("Transient error"))
        .thenReturn(response503)
        .thenReturn(response200);

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    HttpResponse<String> result = handler.call(mockClient, mockRequest, bodyHandler);

    verify(mockClient, times(3))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
    assertThat(result.statusCode()).isEqualTo(200);
    // Retry delays: 50ms (after exception) + 100ms (after 503) = 150ms total.
    assertThat(clock.now()).isEqualTo(start.plus(Duration.ofMillis(150)));
  }

  @Test
  public void testRetriesConnectTimeoutButNotRequestTimeout()
      throws IOException, InterruptedException {
    // java.net.http raises HttpConnectTimeoutException for HttpClient.connectTimeout() and its
    // superclass HttpTimeoutException for HttpRequest.timeout(), never SocketTimeoutException. A
    // request that timed out may already have been applied, so only the connect timeout is retried.
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(3)
            .initDelayMs(10L)
            .delayMultiplier(1.0)
            .delayJitterFactor(0.0)
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:8080/api/slow"))
            .POST(HttpRequest.BodyPublishers.ofString("{}"))
            .build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response200 = createMockResponse(200, "Success");
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenThrow(new java.net.http.HttpConnectTimeoutException("connect timed out"))
        .thenReturn(response200);
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);

    assertThat(handler.call(mockClient, mockRequest, bodyHandler).statusCode()).isEqualTo(200);
    verify(mockClient, times(2))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());

    HttpClient timingOutClient = mock(HttpClient.class);
    when(timingOutClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenThrow(new java.net.http.HttpTimeoutException("request timed out"))
        .thenReturn(response200);

    assertThatThrownBy(() -> handler.call(timingOutClient, mockRequest, bodyHandler))
        .isInstanceOf(java.net.http.HttpTimeoutException.class)
        .hasMessage("request timed out");
    verify(timingOutClient, times(1))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
  }

  @Test
  public void testRetriesExhaustedOnRetryableStatusReturnsLastResponse()
      throws IOException, InterruptedException {
    // When every attempt returns a retryable status (e.g., 429), the handler should return the
    // last response so the caller can see the original status code / body, not a synthetic
    // IOException.
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(3)
            .initDelayMs(100L)
            .delayMultiplier(2.0)
            .delayJitterFactor(0.0)
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/rate-limited")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response429 = createMockResponse(429, "Rate limit body");
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(response429);

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    HttpResponse<String> result = handler.call(mockClient, mockRequest, bodyHandler);

    verify(mockClient, times(3))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
    assertThat(result.statusCode()).isEqualTo(429);
    // Body from the original response survives the retry loop.
    assertThat(result.body()).isEqualTo("Rate limit body");
    // Only the 2 retries sleep (100ms + 200ms), not the final failed attempt.
    assertThat(clock.now()).isEqualTo(start.plus(Duration.ofMillis(300)));
  }

  @Test
  public void testSingleAttemptPolicyDoesNotSleep() throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder().maxAttempts(1).initDelayMs(100L).build();
    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/unavailable")).build();
    HttpResponse<String> response503 = createMockResponse(503, "Service Unavailable");
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(response503);

    Instant start = clock.now();
    HttpResponse<String> result =
        new HttpRetryHandler(retryPolicy, clock)
            .call(mockClient, mockRequest, HttpResponse.BodyHandlers.ofString());

    verify(mockClient, times(1))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
    assertThat(result.statusCode()).isEqualTo(503);
    assertThat(clock.now()).isEqualTo(start);
  }

  @Test
  public void testSingleAttemptPolicyRethrowsWithoutSleeping()
      throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder().maxAttempts(1).initDelayMs(100L).build();
    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/slow")).build();
    java.net.SocketTimeoutException timeout = new java.net.SocketTimeoutException("timed out");
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenThrow(timeout);

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);

    assertThatThrownBy(
            () -> handler.call(mockClient, mockRequest, HttpResponse.BodyHandlers.ofString()))
        .isSameAs(timeout);
    verify(mockClient, times(1))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
    assertThat(clock.now()).isEqualTo(start);
  }

  @Test
  public void testCustomPolicyCanStopRetryingBeforeMaxAttempts()
      throws IOException, InterruptedException {
    RetryPolicy retryPolicy =
        new RetryPolicy() {
          @Override
          public int maxAttempts() {
            return 5;
          }

          @Override
          public Duration sleepTime(int attempt) {
            return Duration.ofMillis(100);
          }

          @Override
          public boolean allowRetry(int attempt) {
            return attempt < 2;
          }
        };
    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/unavailable")).build();
    HttpResponse<String> response503 = createMockResponse(503, "Service Unavailable");
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(response503);

    Instant start = clock.now();
    HttpResponse<String> result =
        new HttpRetryHandler(retryPolicy, clock)
            .call(mockClient, mockRequest, HttpResponse.BodyHandlers.ofString());

    verify(mockClient, times(2))
        .send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any());
    assertThat(result.statusCode()).isEqualTo(503);
    assertThat(clock.now()).isEqualTo(start.plus(Duration.ofMillis(100)));
  }

  @Test
  public void testRetriesExhaustedOnRecoverableExceptionStillThrows() {
    // Regression guard: when every attempt throws a recoverable IOException, the handler
    // should still propagate the original exception (not swallow it into a response).
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(2)
            .initDelayMs(10L)
            .delayMultiplier(1.0)
            .delayJitterFactor(0.0)
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/flaky")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    java.net.SocketTimeoutException timeout = new java.net.SocketTimeoutException("timed out");
    try {
      when(mockClient.send(
              ArgumentMatchers.any(HttpRequest.class),
              ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
          .thenThrow(timeout);
    } catch (IOException | InterruptedException e) {
      throw new RuntimeException(e);
    }

    Instant start = clock.now();
    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    assertThatThrownBy(() -> handler.call(mockClient, mockRequest, bodyHandler)).isSameAs(timeout);
    // Only the single retry sleeps, not the final failed attempt.
    assertThat(clock.now()).isEqualTo(start.plus(Duration.ofMillis(10)));
  }

  @Test
  public void testExceptionThenRetryableResponseReturnsResponse()
      throws IOException, InterruptedException {
    // The per-iteration reset of lastException / lastResponse is load-bearing: if attempts 1-2
    // throw a recoverable exception and attempt 3 returns a retryable status, the final result
    // should be the retryable response (not the stale exception).
    RetryPolicy retryPolicy =
        JitterDelayRetryPolicy.builder()
            .maxAttempts(3)
            .initDelayMs(10L)
            .delayMultiplier(1.0)
            .delayJitterFactor(0.0)
            .build();

    HttpClient mockClient = mock(HttpClient.class);
    HttpRequest mockRequest =
        HttpRequest.newBuilder().uri(URI.create("http://localhost:8080/api/mixed")).build();
    HttpResponse.BodyHandler<String> bodyHandler = HttpResponse.BodyHandlers.ofString();

    HttpResponse<String> response429 = createMockResponse(429, "Too Many Requests");
    when(mockClient.send(
            ArgumentMatchers.any(HttpRequest.class),
            ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenThrow(new java.net.SocketTimeoutException("attempt 1"))
        .thenThrow(new java.net.SocketTimeoutException("attempt 2"))
        .thenReturn(response429);

    HttpRetryHandler handler = new HttpRetryHandler(retryPolicy, clock);
    HttpResponse<String> result = handler.call(mockClient, mockRequest, bodyHandler);

    assertThat(result.statusCode()).isEqualTo(429);
    assertThat(result.body()).isEqualTo("Too Many Requests");
  }

  @SuppressWarnings("unchecked")
  private <T> HttpResponse<T> createMockResponse(int statusCode, T body) {
    HttpResponse<T> response = mock(HttpResponse.class);
    when(response.statusCode()).thenReturn(statusCode);
    when(response.body()).thenReturn(body);
    return response;
  }
}
