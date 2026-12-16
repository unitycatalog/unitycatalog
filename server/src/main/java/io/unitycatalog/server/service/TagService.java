package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.FUNCTION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Put;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.model.CreateTag;
import io.unitycatalog.server.model.ListTagAssignmentsResponse;
import io.unitycatalog.server.model.ListTagsResponse;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TagAssignment;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TagRepository;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Map;
import java.util.Optional;

/**
 * The tag endpoints: assign, read and remove tags on catalogs, schemas, tables and functions, and
 * find assignments across them.
 */
public class TagService extends AuthorizedService implements UnityCatalogRestService {
  private static final String CATALOG_WRITE_AUTH =
      "#authorize(#principal, #metastore, OWNER) || #authorizeAny(#principal, #catalog, OWNER,"
          + " APPLY_TAG)";
  private static final String SCHEMA_WRITE_AUTH =
      "#authorize(#principal, #metastore, OWNER) || #authorizeAny(#principal, #schema, OWNER,"
          + " APPLY_TAG)";
  private static final String TABLE_WRITE_AUTH =
      "#authorize(#principal, #metastore, OWNER) || #authorizeAny(#principal, #table, OWNER,"
          + " APPLY_TAG)";
  private static final String FUNCTION_WRITE_AUTH =
      "#authorize(#principal, #metastore, OWNER) || #authorizeAny(#principal, #function, OWNER,"
          + " APPLY_TAG)";

  private final TagRepository tagRepository;
  private final KnowledgeReadFilter readFilter;

  public TagService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties,
      KnowledgeReadFilter readFilter) {
    super(authorizer, repositories, serverProperties);
    this.tagRepository = repositories.getTagRepository();
    this.readFilter = readFilter;
  }

  @Put("/catalogs/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(CATALOG_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse setCatalogTag(
      @Param("full_name") @AuthorizeResourceKey(CATALOG) String fullName,
      @Param("tag_key") String tagKey,
      CreateTag createTag) {
    return setTag(CATALOG, fullName, tagKey, createTag);
  }

  @Get("/catalogs/{full_name}/tags")
  @AuthorizeExpression(AuthorizeExpressions.GET_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getCatalogTags(
      @Param("full_name") @AuthorizeResourceKey(CATALOG) String fullName) {
    return listTags(CATALOG, fullName);
  }

  @Delete("/catalogs/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(CATALOG_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteCatalogTag(
      @Param("full_name") @AuthorizeResourceKey(CATALOG) String fullName,
      @Param("tag_key") String tagKey) {
    return deleteTag(CATALOG, fullName, tagKey);
  }

  @Put("/schemas/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(SCHEMA_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse setSchemaTag(
      @Param("full_name") @AuthorizeResourceKey(SCHEMA) String fullName,
      @Param("tag_key") String tagKey,
      CreateTag createTag) {
    return setTag(SCHEMA, fullName, tagKey, createTag);
  }

  @Get("/schemas/{full_name}/tags")
  @AuthorizeExpression(AuthorizeExpressions.GET_SCHEMA)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getSchemaTags(
      @Param("full_name") @AuthorizeResourceKey(SCHEMA) String fullName) {
    return listTags(SCHEMA, fullName);
  }

  @Delete("/schemas/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(SCHEMA_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteSchemaTag(
      @Param("full_name") @AuthorizeResourceKey(SCHEMA) String fullName,
      @Param("tag_key") String tagKey) {
    return deleteTag(SCHEMA, fullName, tagKey);
  }

  @Put("/tables/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(TABLE_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse setTableTag(
      @Param("full_name") @AuthorizeResourceKey(TABLE) String fullName,
      @Param("tag_key") String tagKey,
      CreateTag createTag) {
    return setTag(TABLE, fullName, tagKey, createTag);
  }

  @Get("/tables/{full_name}/tags")
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getTableTags(
      @Param("full_name") @AuthorizeResourceKey(TABLE) String fullName) {
    return listTags(TABLE, fullName);
  }

  @Delete("/tables/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(TABLE_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteTableTag(
      @Param("full_name") @AuthorizeResourceKey(TABLE) String fullName,
      @Param("tag_key") String tagKey) {
    return deleteTag(TABLE, fullName, tagKey);
  }

  @Put("/functions/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(FUNCTION_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse setFunctionTag(
      @Param("full_name") @AuthorizeResourceKey(FUNCTION) String fullName,
      @Param("tag_key") String tagKey,
      CreateTag createTag) {
    return setTag(FUNCTION, fullName, tagKey, createTag);
  }

  @Get("/functions/{full_name}/tags")
  @AuthorizeExpression(AuthorizeExpressions.GET_FUNCTION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getFunctionTags(
      @Param("full_name") @AuthorizeResourceKey(FUNCTION) String fullName) {
    return listTags(FUNCTION, fullName);
  }

  @Delete("/functions/{full_name}/tags/{tag_key}")
  @AuthorizeExpression(FUNCTION_WRITE_AUTH)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteFunctionTag(
      @Param("full_name") @AuthorizeResourceKey(FUNCTION) String fullName,
      @Param("tag_key") String tagKey) {
    return deleteTag(FUNCTION, fullName, tagKey);
  }

  @Get("/tags")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse listTags(
      @Param("tag_key") Optional<String> tagKey,
      @Param("tag_value") Optional<String> tagValue,
      @Param("securable_type") Optional<String> securableType,
      @Param("catalog_name") Optional<String> catalogName,
      @Param("schema_name") Optional<String> schemaName,
      @Param("max_results") Optional<Integer> maxResults,
      @Param("page_token") Optional<String> pageToken) {
    ListTagAssignmentsResponse response =
        tagRepository.listAssignments(
            tagKey.orElse(null),
            tagValue.orElse(null),
            securableType.map(SecurableType::fromValue).orElse(null),
            catalogName.orElse(null),
            schemaName.orElse(null),
            maxResults.orElse(null),
            pageToken.orElse(null),
            readFilter);
    return HttpResponse.ofJson(response);
  }

  private HttpResponse setTag(
      SecurableType securableType, String fullName, String tagKey, CreateTag createTag) {
    TagAssignment assignment =
        tagRepository.setTag(securableType, fullName, tagKey, createTag.getTagValue());
    return HttpResponse.ofJson(assignment);
  }

  private HttpResponse listTags(SecurableType securableType, String fullName) {
    ListTagsResponse response = tagRepository.listTags(securableType, fullName);
    return HttpResponse.ofJson(response);
  }

  private HttpResponse deleteTag(SecurableType securableType, String fullName, String tagKey) {
    tagRepository.deleteTag(securableType, fullName, tagKey);
    return HttpResponse.ofJson(Map.of());
  }
}
