package io.unitycatalog.server.service;

import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.SINGLE;
import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.EXTERNAL_LOCATION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Patch;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.auth.decorator.BrowseOnlyConverter;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.ListCatalogsResponse;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.UpdateCatalog;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.utils.ObjectName;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Optional;
import lombok.SneakyThrows;

public class CatalogService extends AuthorizedService implements UnityCatalogRestService {
  private final CatalogRepository catalogRepository;
  private final MetastoreRepository metastoreRepository;

  @SneakyThrows
  public CatalogService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    super(authorizer, repositories, serverProperties);
    this.catalogRepository = repositories.getCatalogRepository();
    this.metastoreRepository = repositories.getMetastoreRepository();
  }

  /**
   * Creating a catalog requires one of OWNER or CREATE_CATALOG permission on metastore.
   * Additionally, if a {@code storage_root} is specified:
   *
   * <ul>
   *   <li>The path has to map to an external_location, not anything else (tables, volumes, models),
   *       to make sure the path isn't under any existing data securables.
   *   <li>User needs to have OWNER or CREATE_MANAGED_STORAGE permission on the external location.
   * </ul>
   *
   * {@code storage_root} is annotated as both a {@link AuthorizeResourceKey} (which maps to owning
   * resource) and {@link AuthorizeKey} (which is simply the raw value of storage_root). This is
   * done so that the expression can check both: 1. if parameter is specified, and 2. which external
   * location (rather than tables etc.) owns the path.
   */
  @Post("")
  @AuthorizeExpression(
      """
        #authorizeAny(#principal, #metastore, OWNER, CREATE_CATALOG) &&
        (#storage_root == null ||
         (#no_overlap_with_data_securable &&
          #external_location != null &&
          #authorizeAny(#principal, #external_location, OWNER, CREATE_MANAGED_STORAGE)))
      """)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse createCatalog(
      @AuthorizeResourceKey(value = EXTERNAL_LOCATION, key = "storage_root")
          @AuthorizeKey(key = "storage_root")
          CreateCatalog createCatalog) {
    CatalogInfo catalogInfo = catalogRepository.addCatalog(createCatalog);
    initializeBasicAuthorization(catalogInfo.getId());
    return HttpResponse.ofJson(catalogInfo);
  }

  @Get("")
  @AuthorizeExpression(AuthorizeExpressions.GET_CATALOG)
  @ResponseAuthorizeFilter(browse = AuthorizeExpressions.BROWSE_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse listCatalogs(
      @Param("max_results") Optional<Integer> maxResults,
      @Param("page_token") Optional<String> pageToken,
      @Param("include_browse") Optional<Boolean> includeBrowse) {
    ListCatalogsResponse listCatalogsResponse =
        catalogRepository.listCatalogs(maxResults, pageToken);
    applyResponseFilter(
        SecurableType.CATALOG,
        listCatalogsResponse.getCatalogs(),
        BrowseOnlyConverter::toBrowseOnly);
    return HttpResponse.ofJson(listCatalogsResponse);
  }

  @Get("/{name}")
  @AuthorizeExpression(AuthorizeExpressions.GET_CATALOG)
  @ResponseAuthorizeFilter(mode = SINGLE, browse = AuthorizeExpressions.BROWSE_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getCatalog(
      @Param("name") @AuthorizeResourceKey(CATALOG) ObjectName nameParam,
      @Param("include_browse") Optional<Boolean> includeBrowse) {
    String name = nameParam.value();

    return HttpResponse.ofJson(
        applyGetResponseFilter(
            SecurableType.CATALOG,
            catalogRepository.getCatalog(name),
            BrowseOnlyConverter::toBrowseOnly));
  }

  @Patch("/{name}")
  @AuthorizeExpression(
      """
      (#authorizeAny(#principal, #catalog, OWNER, MANAGE) || (
      """
          + AuthorizeExpressions.UPDATE_OWNER
          + """
          )) &&
          (#new_name == null || #authorize(#principal, #catalog, OWNER) ||
            #authorizeAny(#principal, #metastore, OWNER, CREATE_CATALOG))
          """)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse updateCatalog(
      @Param("name") @AuthorizeResourceKey(CATALOG) ObjectName nameParam,
      @AuthorizeKey(key = "owner")
          @AuthorizeKey(key = "new_name")
          @AuthorizeKey(key = "comment")
          @AuthorizeKey(key = "properties")
          UpdateCatalog updateCatalog) {
    String name = nameParam.value();

    CatalogInfo result =
        updateWithOwnerReload(
            updateCatalog.getOwner(),
            beforeCommit -> catalogRepository.updateCatalog(name, updateCatalog, beforeCommit));
    return HttpResponse.ofJson(result);
  }

  @Delete("/{name}")
  @AuthorizeExpression(
      """
      #authorize(#principal, #metastore, OWNER) ||
      #authorizeAny(#principal, #catalog, OWNER, MANAGE)
      """)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteCatalog(
      @Param("name") @AuthorizeResourceKey(CATALOG) ObjectName nameParam,
      @Param("force") Optional<Boolean> force) {
    String name = nameParam.value();

    List<DeletedResource> deleted = catalogRepository.deleteCatalog(name, force.orElse(false));
    clearDeletedResourceAuthorizations(deleted);
    return HttpResponse.of(HttpStatus.OK);
  }
}
