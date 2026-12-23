package io.unitycatalog.server.service;

import static io.unitycatalog.server.auth.AuthorizeExpressions.SCIM_PROVISIONING;
import static io.unitycatalog.server.model.SecurableType.METASTORE;

import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Produces;
import com.linecorp.armeria.server.annotation.StatusCode;
import com.unboundid.scim2.common.BaseScimResource;
import com.unboundid.scim2.common.exceptions.ResourceNotFoundException;
import com.unboundid.scim2.common.messages.ListResponse;
import com.unboundid.scim2.common.types.AttributeDefinition;
import com.unboundid.scim2.common.types.AttributeDefinition.Mutability;
import com.unboundid.scim2.common.types.AttributeDefinition.Type;
import com.unboundid.scim2.common.types.AuthenticationScheme;
import com.unboundid.scim2.common.types.BulkConfig;
import com.unboundid.scim2.common.types.ChangePasswordConfig;
import com.unboundid.scim2.common.types.ETagConfig;
import com.unboundid.scim2.common.types.FilterConfig;
import com.unboundid.scim2.common.types.PatchConfig;
import com.unboundid.scim2.common.types.ResourceTypeResource;
import com.unboundid.scim2.common.types.ResourceTypeResource.SchemaExtension;
import com.unboundid.scim2.common.types.SchemaResource;
import com.unboundid.scim2.common.types.ServiceProviderConfigResource;
import com.unboundid.scim2.common.types.SortConfig;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.exception.Scim2RuntimeException;
import io.unitycatalog.server.utils.Scim2Utils;
import java.net.URI;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * SCIM2 discovery: {@code /scim2/ServiceProviderConfig}, {@code /scim2/ResourceTypes} and {@code
 * /scim2/Schemas}. They describe what {@code scim2/Users} and {@code scim2/Groups} support and are
 * the same on every server.
 */
public class Scim2DiscoveryService implements ScimService {
  private static final String CORE_SCHEMA = "urn:ietf:params:scim:schemas:core:2.0:";
  // The page size a list request gets when it has no count, and the most it can ask for.
  static final int DEFAULT_PAGE_SIZE = 50;
  static final int MAX_PAGE_SIZE = 100;

  private static final ServiceProviderConfigResource SERVICE_PROVIDER_CONFIG =
      new ServiceProviderConfigResource(
          null,
          new PatchConfig(true),
          new BulkConfig(false, 0, 0),
          new FilterConfig(true, MAX_PAGE_SIZE),
          new ChangePasswordConfig(false),
          new SortConfig(false),
          new ETagConfig(false),
          List.of(AuthenticationScheme.createOAuth2BearerToken(true)));

  private static final Map<String, ResourceTypeResource> RESOURCE_TYPES =
      indexById(
          List.of(
              resourceType(
                  "User",
                  "/Users",
                  "User account",
                  new SchemaExtension(URI.create(Scim2Utils.OWNER_SCHEMA), false),
                  new SchemaExtension(URI.create(Scim2Utils.USER_SCHEMA), false)),
              resourceType(
                  "Group",
                  "/Groups",
                  "Group of users",
                  new SchemaExtension(URI.create(Scim2Utils.OWNER_SCHEMA), false))));

  private static final Map<String, SchemaResource> SCHEMAS =
      indexById(
          List.of(
              schema(
                  "User",
                  string("userName"),
                  complex("name", string("givenName"), string("familyName"), string("formatted")),
                  string("displayName"),
                  complex("emails", string("value"), string("type"), bool("primary")).multiValued(),
                  bool("active"),
                  string("externalId")),
              schema(
                  "Group",
                  string("displayName"),
                  complex("members", string("value"), string("display"), reference("$ref"))
                      .multiValued(),
                  string("externalId")),
              schema(
                  Scim2Utils.OWNER_SCHEMA,
                  "Owner",
                  string("owner").readOnly(),
                  complex("idpMembers", string("value"), string("display"))
                      .multiValued()
                      .readOnly(),
                  complex("adminMembers", string("value"), string("display"))
                      .multiValued()
                      .readOnly()),
              schema(Scim2Utils.USER_SCHEMA, "User", string("issuer"))));

  @Get("/ServiceProviderConfig")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression(SCIM_PROVISIONING)
  @AuthorizeResourceKey(METASTORE)
  public ServiceProviderConfigResource getServiceProviderConfig() {
    return SERVICE_PROVIDER_CONFIG;
  }

  @Get("/ResourceTypes")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression(SCIM_PROVISIONING)
  @AuthorizeResourceKey(METASTORE)
  public ListResponse<ResourceTypeResource> getResourceTypes() {
    return new ListResponse<>(RESOURCE_TYPES.values());
  }

  @Get("/ResourceTypes/{id}")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression(SCIM_PROVISIONING)
  @AuthorizeResourceKey(METASTORE)
  public ResourceTypeResource getResourceType(@Param("id") String id) {
    return find(RESOURCE_TYPES, id);
  }

  @Get("/Schemas")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression(SCIM_PROVISIONING)
  @AuthorizeResourceKey(METASTORE)
  public ListResponse<SchemaResource> getSchemas() {
    return new ListResponse<>(SCHEMAS.values());
  }

  @Get("/Schemas/{id}")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression(SCIM_PROVISIONING)
  @AuthorizeResourceKey(METASTORE)
  public SchemaResource getSchema(@Param("id") String id) {
    return find(SCHEMAS, id);
  }

  private static <T> T find(Map<String, T> resources, String id) {
    T resource = resources.get(id);
    if (resource == null) {
      throw new Scim2RuntimeException(new ResourceNotFoundException("Not found: " + id));
    }
    return resource;
  }

  private static <T extends BaseScimResource> Map<String, T> indexById(Collection<T> resources) {
    return resources.stream()
        .collect(
            Collectors.toMap(
                BaseScimResource::getId,
                Function.identity(),
                (a, b) -> a,
                java.util.LinkedHashMap::new));
  }

  private static ResourceTypeResource resourceType(
      String name, String endpoint, String text, SchemaExtension... extensions) {
    return new ResourceTypeResource(
        name,
        name,
        text,
        URI.create(endpoint),
        URI.create(CORE_SCHEMA + name),
        extensions.length == 0 ? null : List.of(extensions));
  }

  private static SchemaResource schema(String name, AttributeBuilder... attributes) {
    return schema(CORE_SCHEMA + name, name, attributes);
  }

  private static SchemaResource schema(String id, String name, AttributeBuilder... attributes) {
    return new SchemaResource(
        id,
        name,
        name + " schema",
        java.util.Arrays.stream(attributes).map(AttributeBuilder::build).toList());
  }

  private static AttributeBuilder string(String name) {
    return new AttributeBuilder(name, Type.STRING);
  }

  private static AttributeBuilder bool(String name) {
    return new AttributeBuilder(name, Type.BOOLEAN);
  }

  private static AttributeBuilder reference(String name) {
    return new AttributeBuilder(name, Type.REFERENCE);
  }

  private static AttributeBuilder complex(String name, AttributeBuilder... subAttributes) {
    return new AttributeBuilder(name, Type.COMPLEX, subAttributes);
  }

  /** One attribute of a schema; optional, single-valued and writable unless said otherwise. */
  private static final class AttributeBuilder {
    private final AttributeDefinition.Builder builder = new AttributeDefinition.Builder();

    AttributeBuilder(String name, Type type, AttributeBuilder... subAttributes) {
      builder.setName(name).setType(type).setMutability(Mutability.READ_WRITE);
      for (AttributeBuilder subAttribute : subAttributes) {
        builder.addSubAttributes(subAttribute.build());
      }
    }

    AttributeBuilder readOnly() {
      builder.setMutability(Mutability.READ_ONLY);
      return this;
    }

    AttributeBuilder multiValued() {
      builder.setMultiValued(true);
      return this;
    }

    AttributeDefinition build() {
      return builder.build();
    }
  }
}
