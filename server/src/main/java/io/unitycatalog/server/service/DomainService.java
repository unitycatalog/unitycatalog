package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.DOMAIN;
import static io.unitycatalog.server.model.SecurableType.METASTORE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Patch;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateDomain;
import io.unitycatalog.server.model.UpdateDomain;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** HTTP endpoints for domains bound to free-form tag keys. */
public class DomainService extends AuthorizedService implements UnityCatalogRestService {
  private static final String CREATE_AUTH =
      "#authorizeAny(#principal, #metastore, OWNER, CREATE_DOMAIN)";
  private static final String PARENT_DOMAIN_ID = "parent_domain_id";
  private final DomainRepository domains;

  public DomainService(
      UnityCatalogAuthorizer authorizer, Repositories repositories, ServerProperties properties) {
    super(authorizer, repositories, properties);
    this.domains = repositories.getDomainRepository();
  }

  @Post("")
  @AuthorizeExpression(CREATE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse createDomain(@Param("domain_id") Optional<String> id, CreateDomain input) {
    if (input.getParentDomainId() != null) {
      throw noSubdomains();
    }
    DomainRepository.Created created = domains.create(id.orElse(null), input);
    if (serverProperties.isAuthorizationEnabled()) {
      authorizer.grantAuthorization(
          userRepository.findPrincipalId(), created.id(), Privileges.MANAGE);
    }
    return HttpResponse.ofJson(created.domain());
  }

  @Get("")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse listDomains(
      @Param("page_size") Optional<Integer> pageSize,
      @Param("page_token") Optional<String> pageToken) {
    if (ServiceRequestContext.current().queryParams().contains(PARENT_DOMAIN_ID)) {
      throw noSubdomains();
    }
    isMetastoreAdmin();
    return HttpResponse.ofJson(domains.list(pageSize.orElse(null), pageToken));
  }

  @Get("/{domain_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse getDomain(@Param("domain_id") String id) {
    isMetastoreAdmin();
    return HttpResponse.ofJson(
        domains
            .get(id)
            .orElseThrow(() -> new BaseException(ErrorCode.NOT_FOUND, "Domain not found")));
  }

  @Patch("/{domain_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse updateDomain(
      @Param("domain_id") String id,
      UpdateDomain input,
      @Param("update_mask") Optional<String> updateMask) {
    UUID domain = authorizeDomainManage(id);
    Set<String> mask =
        updateMask
            .map(
                value ->
                    Arrays.stream(value.split(",", -1))
                        .map(String::trim)
                        .collect(Collectors.toUnmodifiableSet()))
            .orElse(Set.of());
    return HttpResponse.ofJson(domains.update(id, domain, input, mask));
  }

  @Delete("/{domain_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse deleteDomain(
      @Param("domain_id") String id, @Param("force") Optional<Boolean> force) {
    UUID domain = authorizeDomainManage(id);
    domains.delete(id, domain, force.orElse(false));
    removeAuthorizations(domain.toString());
    return HttpResponse.ofJson(Map.of());
  }

  /** There are no subdomains, so a request naming a parent domain is rejected. */
  private static BaseException noSubdomains() {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, "subdomains aren't supported");
  }

  private UUID authorizeDomainManage(String id) {
    isMetastoreAdmin();
    UUID domain =
        domains
            .readableUuid(id)
            .orElseThrow(() -> new BaseException(ErrorCode.NOT_FOUND, "Domain not found"));
    authorizeOrThrow(
        "#authorize(#principal, #metastore, OWNER) || #authorize(#principal, #domain, MANAGE)",
        Map.of(METASTORE, getMetastoreId(), DOMAIN, domain));
    return domain;
  }
}
