package io.unitycatalog.server.security;

import io.unitycatalog.server.utils.WildcardAllowlist;

/**
 * An identity provider whose access tokens the server accepts directly in {@code external}
 * authentication mode, configured as {@code server.authentication.idp.<name>.*}.
 *
 * @param name the IdP's name, the same as a SCIM principal's IdP name
 * @param issuer the exact {@code iss} of its tokens, or a pattern whose {@code *} each match one
 *     DNS label
 * @param audience the {@code aud} its tokens must contain
 * @param subjectClaim which claims name the principal
 * @param tokenType the header {@code typ} its tokens must have, or null to accept any
 * @param requiredScope a scope its tokens must carry, or null to require none
 */
public record IdentityProvider(
    String name,
    String issuer,
    String audience,
    SubjectClaim subjectClaim,
    String tokenType,
    String requiredScope) {

  /** Whether the issuer is a pattern with {@code *}, for the tenants of an identity provider. */
  public boolean isIssuerPattern() {
    return issuer.indexOf('*') >= 0;
  }

  /** Whether {@code tokenIssuer} is the issuer, or matches the issuer pattern. */
  public boolean matchesIssuer(String tokenIssuer) {
    return isIssuerPattern()
        ? WildcardAllowlist.forAllowedIssuers(issuer).isAllowed(tokenIssuer)
        : issuer.equals(tokenIssuer);
  }
}
