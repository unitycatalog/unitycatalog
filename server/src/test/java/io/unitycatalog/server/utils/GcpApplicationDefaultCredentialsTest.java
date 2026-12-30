package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.auth.oauth2.UserCredentials;
import java.util.Date;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class GcpApplicationDefaultCredentialsTest {

  @Test
  public void testExtractsEmailFromServiceAccountSigner() {
    ComputeEngineCredentials gce = mock(ComputeEngineCredentials.class);
    when(gce.getAccount()).thenReturn("uc-server@my-project.iam.gserviceaccount.com");
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(gce))
        .contains("uc-server@my-project.iam.gserviceaccount.com");

    ServiceAccountCredentials sa = mock(ServiceAccountCredentials.class);
    when(sa.getAccount()).thenReturn("123456-compute@developer.gserviceaccount.com");
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(sa))
        .contains("123456-compute@developer.gserviceaccount.com");
  }

  @Test
  public void testExtractsEmailFromExternalAccountCredentials() {
    ExternalAccountCredentials external = mock(ExternalAccountCredentials.class);
    when(external.getServiceAccountEmail()).thenReturn("uc-wif@my-project.iam.gserviceaccount.com");
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(external))
        .contains("uc-wif@my-project.iam.gserviceaccount.com");
  }

  @Test
  public void testReturnsEmptyForNonServiceAccountOrNonEmailIdentifier() {
    ComputeEngineCredentials gkePool = mock(ComputeEngineCredentials.class);
    when(gkePool.getAccount()).thenReturn("my-project.svc.id.goog");
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(gkePool)).isEmpty();

    UserCredentials user = mock(UserCredentials.class);
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(user)).isEmpty();

    GoogleCredentials plain =
        GoogleCredentials.create(new AccessToken("tok", new Date(Long.MAX_VALUE)));
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(plain)).isEmpty();
  }

  @Test
  public void testServiceAccountEmailLengthLimit() {
    String domain = "@my-project.iam.gserviceaccount.com";
    String exactMax =
        "a"
                .repeat(
                    GcpApplicationDefaultCredentials.MAX_SERVICE_ACCOUNT_EMAIL_LENGTH
                        - domain.length())
            + domain;
    String overMax = "a" + exactMax;

    assertThat(exactMax).hasSize(GcpApplicationDefaultCredentials.MAX_SERVICE_ACCOUNT_EMAIL_LENGTH);
    assertThat(overMax)
        .hasSize(GcpApplicationDefaultCredentials.MAX_SERVICE_ACCOUNT_EMAIL_LENGTH + 1);
    assertThat(GcpApplicationDefaultCredentials.isValidServiceAccountEmail(exactMax)).isTrue();
    assertThat(GcpApplicationDefaultCredentials.isValidServiceAccountEmail(overMax)).isFalse();

    ComputeEngineCredentials gceAtMax = mock(ComputeEngineCredentials.class);
    when(gceAtMax.getAccount()).thenReturn(exactMax);
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(gceAtMax)).contains(exactMax);

    ComputeEngineCredentials gceOverMax = mock(ComputeEngineCredentials.class);
    when(gceOverMax.getAccount()).thenReturn(overMax);
    assertThat(GcpApplicationDefaultCredentials.serviceAccountEmail(gceOverMax)).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({
    "data-sa@my-project.iam.gserviceaccount.com, true",
    "12345-compute@developer.gserviceaccount.com, true",
    "my-project@appspot.gserviceaccount.com, true",
    "my-project.svc.id.goog, false",
    "data/sa@my-project.iam.gserviceaccount.com, false",
    "data?x=1@my-project.iam.gserviceaccount.com, false",
    "data#frag@my-project.iam.gserviceaccount.com, false",
    "data..sa@my-project.iam.gserviceaccount.com, false"
  })
  public void testIsValidServiceAccountEmail(String candidate, boolean expected) {
    assertThat(GcpApplicationDefaultCredentials.isValidServiceAccountEmail(candidate))
        .isEqualTo(expected);
  }
}
