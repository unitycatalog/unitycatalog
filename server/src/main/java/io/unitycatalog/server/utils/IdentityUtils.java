package io.unitycatalog.server.utils;

import com.auth0.jwt.interfaces.Claim;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.netty.util.AttributeKey;
import io.unitycatalog.server.security.JwtClaim;
import io.unitycatalog.server.service.AuthDecorator;

public class IdentityUtils {
  /**
   * The request attribute that holds whether the caller is a metastore admin. {@code
   * AuthorizedService#isMetastoreAdmin} records it once per request, so the repositories a handler
   * calls see the answer the handler saw.
   */
  public static final AttributeKey<Boolean> METASTORE_ADMIN_ATTR =
      AttributeKey.valueOf(IdentityUtils.class, "METASTORE_ADMIN");

  public static String findPrincipalEmailAddress() {
    ServiceRequestContext ctx = ServiceRequestContext.current();
    DecodedJWT decodedJWT = ctx.attr(AuthDecorator.DECODED_JWT_ATTR);
    // TODO: if/when authorization becomes mandatory, maybe just throw an exception here?
    if (decodedJWT != null) {
      Claim sub = decodedJWT.getClaim(JwtClaim.SUBJECT.key());
      return sub.asString();
    } else {
      return null;
    }
  }

  /**
   * Whether the current request's caller is a metastore admin. False when the request has no
   * recorded answer, so a reader that runs without one hides draft records.
   */
  public static boolean isRequestMetastoreAdmin() {
    ServiceRequestContext ctx = ServiceRequestContext.currentOrNull();
    return ctx != null && Boolean.TRUE.equals(ctx.attr(METASTORE_ADMIN_ATTR));
  }

  private static final AttributeKey<Long> OPERATION_START_ATTR =
      AttributeKey.valueOf(IdentityUtils.class, "OPERATION_START");

  /**
   * The {@link System#nanoTime()} that every policy check of the current request starts its
   * operation at, set on first use. One start per request means one policy reload covers all of its
   * checks, so a request waits out the policy refresh interval at most once. Without a request
   * context, each call gets its own.
   */
  public static long requestOperationStart() {
    ServiceRequestContext ctx = ServiceRequestContext.currentOrNull();
    if (ctx == null) {
      return System.nanoTime();
    }
    Long start = ctx.attr(OPERATION_START_ATTR);
    if (start == null) {
      start = System.nanoTime();
      ctx.setAttr(OPERATION_START_ATTR, start);
    }
    return start;
  }
}
