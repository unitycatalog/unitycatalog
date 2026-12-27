package io.unitycatalog.server.service.iceberg;

import io.unitycatalog.server.auth.decorator.AuthorizeValueExtractor;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;

/**
 * The storage root an Iceberg {@code createNamespace} asks for: its {@code location} property, or
 * null when it has none (an empty value counts as none). It is both the {@code #storage_root} and
 * the {@code #external_location} key of {@link
 * io.unitycatalog.server.auth.AuthorizeExpressions#CREATE_SCHEMA_WITH_STORAGE_ROOT}, the policy UC
 * REST {@code createSchema} applies to its {@code storage_root}.
 */
public class IcebergNamespaceLocationExtractor implements AuthorizeValueExtractor {

  /** The namespace property Iceberg clients send a namespace's location in. */
  public static final String LOCATION = "location";

  @Override
  public Object extract(Object body) {
    return location((CreateNamespaceRequest) body);
  }

  /**
   * @param request the Iceberg create-namespace request
   * @return the requested location, or null when the request has none
   */
  public static String location(CreateNamespaceRequest request) {
    String location = request.properties().get(LOCATION);
    return location == null || location.isEmpty() ? null : location;
  }
}
