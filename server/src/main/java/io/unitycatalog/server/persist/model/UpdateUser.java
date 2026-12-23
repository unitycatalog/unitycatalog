package io.unitycatalog.server.persist.model;

import lombok.Builder;
import lombok.Getter;

@Builder
@Getter
public class UpdateUser {

  private String name;
  private Boolean active;
  private String externalId;
  // The issuer to pin the user to, an empty string to clear the pin, or null to keep it.
  private String issuer;
}
