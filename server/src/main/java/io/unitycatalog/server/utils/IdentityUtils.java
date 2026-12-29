package io.unitycatalog.server.utils;

import com.auth0.jwt.interfaces.Claim;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.security.JwtClaim;
import io.unitycatalog.server.service.AuthDecorator;
import java.util.UUID;

public class IdentityUtils {
  public static String findPrincipalEmailAddress() {
    return principalEmailAddress(ServiceRequestContext.current());
  }

  /**
   * The id of the user row that admitted the current request, or null when the request did not pass
   * through the authentication decorator.
   */
  public static UUID findAdmittedPrincipalId() {
    ServiceRequestContext ctx = ServiceRequestContext.currentOrNull();
    return ctx == null ? null : ctx.attr(AuthDecorator.PRINCIPAL_ID_ATTR);
  }

  /** The caller of {@code ctx}, lower-cased as emails are stored, or null without a token. */
  public static String principalEmailAddress(ServiceRequestContext ctx) {
    DecodedJWT decodedJWT = ctx.attr(AuthDecorator.DECODED_JWT_ATTR);
    // TODO: if/when authorization becomes mandatory, maybe just throw an exception here?
    if (decodedJWT != null) {
      Claim sub = decodedJWT.getClaim(JwtClaim.SUBJECT.key());
      // Emails are stored lower-case, so the caller is recorded in that form whatever the token
      // says.
      return Names.lower(sub.asString());
    } else {
      return null;
    }
  }
}
