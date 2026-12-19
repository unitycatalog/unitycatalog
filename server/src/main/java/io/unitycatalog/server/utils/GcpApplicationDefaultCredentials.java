package io.unitycatalog.server.utils;

import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.ServiceAccountSigner;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.file.NoSuchFileException;
import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/**
 * Loads the server's Google Cloud Application Default Credentials and resolves its service account
 * email when the credentials identify one.
 */
@FunctionalInterface
public interface GcpApplicationDefaultCredentials {
  /**
   * Default implementation backed by {@link GoogleCredentials#getApplicationDefault()}, with a
   * bounded Compute Engine metadata probe fallback to recover if {@code google-auth} cached a
   * negative GCE check during an earlier transient metadata outage.
   */
  GcpApplicationDefaultCredentials DEFAULT =
      withMetadataFallback(
          GoogleCredentials::getApplicationDefault,
          NetHttpTransport::new,
          ComputeEngineCredentials.getMetadataServerUrl(),
          !isBlank(System.getenv("GCE_METADATA_HOST")),
          "true".equalsIgnoreCase(System.getenv("NO_GCE_CHECK")));

  /**
   * Matches a syntactically valid service account email with URL-safe characters only. Disallows
   * whitespace, path separators, query/fragment delimiters, and percent signs because the email is
   * interpolated into the IAM Credentials API path during impersonation.
   */
  Pattern SERVICE_ACCOUNT_EMAIL_PATTERN =
      Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]*@[a-zA-Z0-9][a-zA-Z0-9.-]*\\.[a-zA-Z]{2,}$");

  /**
   * Loads the server's Google Cloud Application Default Credentials.
   *
   * @return the server's default Google credentials
   * @throws IOException if Application Default Credentials are not configured or cannot be loaded
   */
  GoogleCredentials load() throws IOException;

  /**
   * Wraps {@code primary} with a bounded Compute Engine metadata probe fallback.
   *
   * <p>{@code DefaultCredentialsProvider.DEFAULT} in {@code google-auth} caches {@code
   * checkedComputeEngine = true} after its first GCE metadata probe fails, causing subsequent
   * {@link GoogleCredentials#getApplicationDefault()} calls to fail permanently with "Your default
   * credentials were not found" even after the metadata server recovers. When {@code primary} fails
   * with that error and {@code noGceCheck} is false, this wrapper probes {@code metadataServerUrl}
   * once and returns a {@link ComputeEngineCredentials} instance when {@code Metadata-Flavor:
   * Google} is observed, or surfaces transient metadata failures so callers return {@code
   * UNAVAILABLE} instead of {@code FAILED_PRECONDITION}.
   */
  static GcpApplicationDefaultCredentials withMetadataFallback(
      GcpApplicationDefaultCredentials primary,
      HttpTransportFactory transportFactory,
      String metadataServerUrl,
      boolean metadataHostConfigured,
      boolean noGceCheck) {
    AtomicReference<ComputeEngineCredentials> recovered = new AtomicReference<>();
    return () -> {
      ComputeEngineCredentials cached = recovered.get();
      if (cached != null) {
        return cached;
      }
      try {
        return primary.load();
      } catch (IOException primaryFailure) {
        if (noGceCheck || !isNotFoundError(primaryFailure)) {
          throw primaryFailure;
        }
        return probeComputeEngineMetadata(
            primaryFailure, transportFactory, metadataServerUrl, metadataHostConfigured, recovered);
      }
    };
  }

  private static GoogleCredentials probeComputeEngineMetadata(
      IOException primaryFailure,
      HttpTransportFactory transportFactory,
      String metadataServerUrl,
      boolean metadataHostConfigured,
      AtomicReference<ComputeEngineCredentials> recovered)
      throws IOException {
    HttpRequest request =
        transportFactory
            .create()
            .createRequestFactory()
            .buildGetRequest(new GenericUrl(metadataServerUrl));
    request.setLoggingEnabled(false);
    request.setThrowExceptionOnExecuteError(false);
    request.setConnectTimeout(500);
    request.setReadTimeout(500);
    request.getHeaders().set("Metadata-Flavor", "Google");
    HttpResponse response;
    try {
      response = request.execute();
    } catch (SocketTimeoutException | ConnectException e) {
      if (metadataHostConfigured) {
        throw new IOException("Could not reach Compute Engine metadata server.", e);
      }
      throw primaryFailure;
    } catch (IOException e) {
      throw primaryFailure;
    }
    try {
      int status = response.getStatusCode();
      if (status == 200 && hasGoogleMetadataFlavor(response.getHeaders())) {
        ComputeEngineCredentials credentials =
            ComputeEngineCredentials.newBuilder().setHttpTransportFactory(transportFactory).build();
        recovered.compareAndSet(null, credentials);
        return recovered.get();
      }
      if (status >= 500 || status == 408 || status == 429) {
        throw new IOException(
            "Transient error from Compute Engine metadata server (HTTP " + status + ").");
      }
      throw primaryFailure;
    } finally {
      response.disconnect();
    }
  }

  private static boolean hasGoogleMetadataFlavor(HttpHeaders headers) {
    Object header = headers.get("Metadata-Flavor");
    if (header instanceof Collection<?> values) {
      return values.stream().anyMatch(v -> "Google".equals(String.valueOf(v)));
    }
    return "Google".equals(String.valueOf(header));
  }

  private static boolean isNotFoundError(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      String message = cause.getMessage();
      if (message != null && message.contains("Your default credentials were not found")) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns true when {@code failure} indicates missing or invalid Application Default Credentials
   * configuration (permanent, {@code FAILED_PRECONDITION}) rather than a transient metadata or
   * network error ({@code UNAVAILABLE}).
   */
  static boolean isMissingConfiguration(Throwable failure) {
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < 10; depth++, cause = cause.getCause()) {
      if (cause instanceof HttpResponseException response) {
        int status = response.getStatusCode();
        return status >= 400 && status < 500 && status != 408 && status != 429;
      }
      if (cause instanceof FileNotFoundException
          || cause instanceof NoSuchFileException
          || cause instanceof IllegalArgumentException) {
        return true;
      }
      String message = cause.getMessage();
      if (message != null
          && (message.contains("Your default credentials were not found")
              || message.contains("Error reading credential file")
              || message.contains("File does not exist"))) {
        return true;
      }
    }
    return false;
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  /**
   * Returns the service account email of {@code credentials}, if they identify a service account.
   *
   * <p>Service-account-backed credentials ({@code ComputeEngineCredentials}, {@code
   * ServiceAccountCredentials}, {@code ImpersonatedCredentials}) implement {@link
   * ServiceAccountSigner} and return their account email; {@link ExternalAccountCredentials}
   * returns its impersonated service account email when configured. Other credential types (such as
   * user credentials) return empty.
   *
   * @param credentials the loaded Google credentials
   * @return the service account email, or empty if the credentials do not identify one
   */
  static Optional<String> serviceAccountEmail(GoogleCredentials credentials) {
    String email = null;
    if (credentials instanceof ServiceAccountSigner signer) {
      email = signer.getAccount();
    } else if (credentials instanceof ExternalAccountCredentials external) {
      email = external.getServiceAccountEmail();
    }
    return isValidServiceAccountEmail(email) ? Optional.of(email) : Optional.empty();
  }

  /**
   * Returns true if {@code value} is a syntactically valid service account email (for example,
   * {@code my-sa@my-project.iam.gserviceaccount.com}) rather than a blank string, a non-email
   * account identifier (such as a GKE Workload Identity pool {@code my-project.svc.id.goog}), or a
   * value containing whitespace or URL-unsafe characters.
   */
  static boolean isValidServiceAccountEmail(String value) {
    if (value == null || value.isBlank() || value.contains("..")) {
      return false;
    }
    return SERVICE_ACCOUNT_EMAIL_PATTERN.matcher(value).matches();
  }
}
