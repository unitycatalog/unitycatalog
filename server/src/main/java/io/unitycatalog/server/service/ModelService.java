package io.unitycatalog.server.service;

import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.SINGLE;
import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.REGISTERED_MODEL;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;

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
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKeys;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.auth.decorator.BrowseOnlyConverter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateModelVersion;
import io.unitycatalog.server.model.CreateRegisteredModel;
import io.unitycatalog.server.model.FinalizeModelVersion;
import io.unitycatalog.server.model.ListRegisteredModelsResponse;
import io.unitycatalog.server.model.ModelVersionInfo;
import io.unitycatalog.server.model.RegisteredModelInfo;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.UpdateModelVersion;
import io.unitycatalog.server.model.UpdateRegisteredModel;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.ModelRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.utils.ObjectName;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Optional;
import lombok.SneakyThrows;

public class ModelService extends AuthorizedService implements UnityCatalogRestService {

  private final ModelRepository modelRepository;
  private final SchemaRepository schemaRepository;
  private final CatalogRepository catalogRepository;
  private final MetastoreRepository metastoreRepository;

  @SneakyThrows
  public ModelService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    super(authorizer, repositories, serverProperties);
    this.catalogRepository = repositories.getCatalogRepository();
    this.schemaRepository = repositories.getSchemaRepository();
    this.modelRepository = repositories.getModelRepository();
    this.metastoreRepository = repositories.getMetastoreRepository();
  }

  @Post("")
  @AuthorizeExpression(
      """
      (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
          #authorize(#principal, #schema, OWNER)) ||
      (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
          #authorizeAll(#principal, #schema, USE_SCHEMA, CREATE_MODEL)) ||
      (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
          #authorizeAll(#principal, #schema, USE_SCHEMA, CREATE_FUNCTION))
      """)
  public HttpResponse createRegisteredModel(
      @AuthorizeResourceKeys({
            @AuthorizeResourceKey(value = SCHEMA, key = "schema_name"),
            @AuthorizeResourceKey(value = CATALOG, key = "catalog_name")
          })
          CreateRegisteredModel createRegisteredModel) {
    assert createRegisteredModel != null;
    RegisteredModelInfo createRegisteredModelResponse =
        modelRepository.createRegisteredModel(createRegisteredModel);

    String catalogName = createRegisteredModelResponse.getCatalogName();
    String schemaName = createRegisteredModelResponse.getSchemaName();
    SchemaInfo schemaInfo = schemaRepository.getSchema(catalogName + "." + schemaName);
    String modelId = createRegisteredModelResponse.getId();
    initializeHierarchicalAuthorization(modelId, schemaInfo.getSchemaId());

    return HttpResponse.ofJson(createRegisteredModelResponse);
  }

  private static final String LIST_AND_GET_AUTH_EXPRESSION =
      """
      #authorizeAny(#principal, #metastore, OWNER, READ_METADATA) ||
      #authorizeAny(#principal, #catalog, OWNER, MANAGE, READ_METADATA) ||
      (#authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #schema, OWNER, MANAGE, READ_METADATA)) ||
      (#authorize(#principal, #schema, USE_SCHEMA) &&
          #authorize(#principal, #catalog, USE_CATALOG) &&
          #authorizeAny(#principal, #registered_model, OWNER, MANAGE, EXECUTE, READ_METADATA))
      """;

  @Get("")
  @AuthorizeExpression(LIST_AND_GET_AUTH_EXPRESSION)
  @ResponseAuthorizeFilter(browse = AuthorizeExpressions.BROWSE_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse listRegisteredModels(
      @Param("catalog_name") Optional<ObjectName> catalogNameParam,
      @Param("schema_name") Optional<ObjectName> schemaNameParam,
      @Param("max_results") Optional<Integer> maxResults,
      @Param("page_token") Optional<String> pageToken,
      @Param("include_browse") Optional<Boolean> includeBrowse) {
    Optional<String> catalogName = catalogNameParam.map(ObjectName::value);
    Optional<String> schemaName = schemaNameParam.map(ObjectName::value);
    ListRegisteredModelsResponse listRegisteredModelsResponse =
        modelRepository.listRegisteredModels(catalogName, schemaName, maxResults, pageToken);
    applyResponseFilter(
        SecurableType.REGISTERED_MODEL,
        listRegisteredModelsResponse.getRegisteredModels(),
        BrowseOnlyConverter::toBrowseOnly);
    return HttpResponse.ofJson(listRegisteredModelsResponse);
  }

  @Get("/{full_name}")
  @AuthorizeExpression(LIST_AND_GET_AUTH_EXPRESSION)
  @ResponseAuthorizeFilter(mode = SINGLE, browse = AuthorizeExpressions.BROWSE_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getRegisteredModel(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameArgParam,
      @Param("include_browse") Optional<Boolean> includeBrowse) {
    String fullNameArg = fullNameArgParam.value();
    assert fullNameArg != null;
    RegisteredModelInfo registeredModelInfo = modelRepository.getRegisteredModel(fullNameArg);
    return HttpResponse.ofJson(
        applyGetResponseFilter(
            SecurableType.REGISTERED_MODEL,
            registeredModelInfo,
            BrowseOnlyConverter::toBrowseOnly));
  }

  @Patch("/{full_name}")
  @AuthorizeExpression(
      "("
          + AuthorizeExpressions.UPDATE_REGISTERED_MODEL
          + " || ("
          + AuthorizeExpressions.UPDATE_OWNER
          + """
          )) &&
          (#new_name == null ||
            (#authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
              #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
              #authorizeAny(#principal, #schema, OWNER, CREATE_MODEL, CREATE_FUNCTION)) ||
            (!#strict_privilege_checks &&
              (#authorize(#principal, #catalog, OWNER) ||
                (#authorize(#principal, #catalog, USE_CATALOG) &&
                    #authorize(#principal, #schema, OWNER)) ||
                (#authorize(#principal, #catalog, USE_CATALOG) &&
                  #authorize(#principal, #schema, USE_SCHEMA) &&
                      #authorize(#principal, #registered_model, OWNER)))))
          """)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse updateRegisteredModel(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @AuthorizeKey(key = "owner") @AuthorizeKey(key = "new_name") @AuthorizeKey(key = "comment")
          UpdateRegisteredModel updateRegisteredModel) {
    String fullName = fullNameParam.value();
    assert updateRegisteredModel != null;
    validateOwnerTransfer(updateRegisteredModel.getOwner());
    RegisteredModelInfo updateRegisteredModelResponse =
        updateWithOwnerReload(
            updateRegisteredModel.getOwner(),
            beforeCommit ->
                modelRepository.updateRegisteredModel(
                    fullName, updateRegisteredModel, beforeCommit));
    return HttpResponse.ofJson(updateRegisteredModelResponse);
  }

  @Delete("/{full_name}")
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_REGISTERED_MODEL)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteRegisteredModel(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @Param("force") Optional<Boolean> force) {
    String fullName = fullNameParam.value();
    RegisteredModelInfo registeredModelInfo = modelRepository.getRegisteredModel(fullName);
    modelRepository.deleteRegisteredModel(fullName, force.orElse(false));

    SchemaInfo schemaInfo =
        schemaRepository.getSchema(
            registeredModelInfo.getCatalogName() + "." + registeredModelInfo.getSchemaName());
    removeHierarchicalAuthorizations(registeredModelInfo.getId(), schemaInfo.getSchemaId());

    return HttpResponse.of(HttpStatus.OK);
  }

  @Post("/versions")
  @AuthorizeExpression(AuthorizeExpressions.CREATE_MODEL_VERSION)
  public HttpResponse createModelVersion(
      @AuthorizeResourceKeys({
            @AuthorizeResourceKey(value = CATALOG, key = "catalog_name"),
            @AuthorizeResourceKey(value = SCHEMA, key = "schema_name"),
            @AuthorizeResourceKey(value = REGISTERED_MODEL, key = "model_name")
          })
          CreateModelVersion createModelVersion) {
    assert createModelVersion != null;
    assert createModelVersion.getModelName() != null;
    assert createModelVersion.getCatalogName() != null;
    assert createModelVersion.getSchemaName() != null;
    assert createModelVersion.getSource() != null;
    ModelVersionInfo createModelVersionResponse =
        modelRepository.createModelVersion(createModelVersion);
    return HttpResponse.ofJson(createModelVersionResponse);
  }

  @Get("/{full_name}/versions")
  @AuthorizeExpression(LIST_AND_GET_AUTH_EXPRESSION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse listModelVersions(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @Param("max_results") Optional<Integer> maxResults,
      @Param("page_token") Optional<String> pageToken) {
    String fullName = fullNameParam.value();
    return HttpResponse.ofJson(modelRepository.listModelVersions(fullName, maxResults, pageToken));
  }

  @Get("/{full_name}/versions/{version}")
  @AuthorizeExpression(LIST_AND_GET_AUTH_EXPRESSION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getModelVersion(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @Param("version") Long version) {
    String fullName = fullNameParam.value();
    assert fullName != null && version != null;
    ModelVersionInfo modelVersionInfo = modelRepository.getModelVersion(fullName, version);
    return HttpResponse.ofJson(modelVersionInfo);
  }

  @Patch("/{full_name}/versions/{version}")
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_REGISTERED_MODEL)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse updateModelVersion(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @Param("version") Long version,
      UpdateModelVersion updateModelVersion) {
    String fullName = fullNameParam.value();
    assert updateModelVersion != null;
    ModelVersionInfo updateModelVersionResponse =
        modelRepository.updateModelVersion(fullName, version, updateModelVersion);
    return HttpResponse.ofJson(updateModelVersionResponse);
  }

  @Delete("/{full_name}/versions/{version}")
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_REGISTERED_MODEL)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteModelVersion(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @Param("version") Long version) {
    String fullName = fullNameParam.value();
    modelRepository.deleteModelVersion(fullName, version);
    return HttpResponse.of(HttpStatus.OK);
  }

  @Patch("/{full_name}/versions/{version}/finalize")
  @AuthorizeExpression(AuthorizeExpressions.CREATE_MODEL_VERSION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse finalizeModelVersion(
      @Param("full_name") @AuthorizeResourceKey(REGISTERED_MODEL) ObjectName fullNameParam,
      @Param("version") Long version,
      FinalizeModelVersion finalizeModelVersion) {
    String fullName = fullNameParam.value();
    assert finalizeModelVersion != null;
    // Authorization is evaluated against the URL model version, but the mutation targets the one
    // named in the request body. Reject a mismatch so a caller authorized on the URL target cannot
    // finalize a different model version named in the body.
    if (!fullName.equals(finalizeModelVersion.getFullName())
        || !version.equals(finalizeModelVersion.getVersion())) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Path and request-body model version must match.");
    }
    ModelVersionInfo finalizeModelVersionResponse =
        modelRepository.finalizeModelVersion(finalizeModelVersion);
    return HttpResponse.ofJson(finalizeModelVersionResponse);
  }
}
