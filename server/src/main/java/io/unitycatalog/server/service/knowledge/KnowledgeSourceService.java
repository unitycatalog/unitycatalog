package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.model.SecurableType.METASTORE;

import com.fasterxml.jackson.databind.JsonNode;
import com.linecorp.armeria.common.HttpResponse;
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
import io.unitycatalog.server.model.KnowledgeSource;
import io.unitycatalog.server.model.ListKnowledgeSourcesResponse;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.knowledge.KnowledgeSourceRepository;
import io.unitycatalog.server.persist.knowledge.SyncRepository;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TextUtils;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Serves knowledge source CRUD and snippet sync, restricted to admins when auth is enabled. */
public class KnowledgeSourceService extends AuthorizedService implements UnityCatalogRestService {
  private static final String WRITE_AUTHORIZATION = "#authorize(#principal, #metastore, OWNER)";
  private static final int DEFAULT_PAGE_SIZE = 50;
  private static final int MAX_PAGE_SIZE = 100;
  private static final int MAX_DISPLAY_NAME_LENGTH = 200;
  private static final int MAX_DESCRIPTION_LENGTH = 4096;
  private static final String DISPLAY_NAME = "display_name";
  private static final String DESCRIPTION = "description";
  private static final Set<String> UPDATABLE_FIELDS = Set.of(DISPLAY_NAME, DESCRIPTION);

  private final KnowledgeSourceRepository knowledgeSourceRepository;
  private final SyncRepository syncRepository;
  private final int maxMergeItems;

  public KnowledgeSourceService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    super(authorizer, repositories, serverProperties);
    this.knowledgeSourceRepository = repositories.getKnowledgeSourceRepository();
    this.syncRepository = repositories.getSyncRepository();
    this.maxMergeItems = Integer.parseInt(serverProperties.get(Property.KNOWLEDGE_MAX_MERGE_ITEMS));
  }

  @Post("/sources")
  @AuthorizeExpression(WRITE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse createKnowledgeSource(
      @Param("request_id") Optional<String> requestId, KnowledgeSource body) {
    requireAdmin();
    body.setDisplayName(displayName(body.getDisplayName()));
    validateDescription(body.getDescription());
    KnowledgeSource created =
        knowledgeSourceRepository.create(
            body, IdentityUtils.findPrincipalEmailAddress(), parseRequestId(requestId));
    return HttpResponse.ofJson(withMaxMergeItems(created));
  }

  @Get("/sources")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse listKnowledgeSources(
      @Param("page_size") Optional<Integer> pageSize,
      @Param("page_token") Optional<String> pageToken) {
    requireAdmin();
    int size = KnowledgePageToken.pageSize(pageSize.orElse(null), MAX_PAGE_SIZE, DEFAULT_PAGE_SIZE);
    ListKnowledgeSourcesResponse response = knowledgeSourceRepository.list(size, pageToken);
    response.getSources().forEach(this::withMaxMergeItems);
    return HttpResponse.ofJson(response);
  }

  @Get("/sources/{source_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse getKnowledgeSource(@Param("source_id") String sourceId) {
    requireAdmin();
    KnowledgeSource source = knowledgeSourceRepository.get(parseSourceId(sourceId));
    return HttpResponse.ofJson(withMaxMergeItems(source));
  }

  @Patch("/sources/{source_id}")
  @AuthorizeExpression(WRITE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse updateKnowledgeSource(
      @Param("source_id") String sourceId,
      @Param("update_mask") Optional<String> updateMask,
      KnowledgeSource body) {
    requireAdmin();
    Set<String> mask = parseUpdateMask(updateMask);
    KnowledgeSource patch = patchFor(body, mask);
    KnowledgeSource updated =
        knowledgeSourceRepository.update(parseSourceId(sourceId), patch, mask);
    return HttpResponse.ofJson(withMaxMergeItems(updated));
  }

  @Delete("/sources/{source_id}")
  @AuthorizeExpression(WRITE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteKnowledgeSource(@Param("source_id") String sourceId) {
    requireAdmin();
    knowledgeSourceRepository.delete(parseSourceId(sourceId));
    return HttpResponse.ofJson(Map.of());
  }

  /**
   * Merges items into the source's running run. The body is read as JSON, not as the generated
   * model, so that a field a merge doesn't accept is rejected instead of ignored.
   */
  @Post("/sources/{source_id}/merge")
  @AuthorizeExpression(WRITE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse mergeKnowledgeSourceItems(
      @Param("source_id") String sourceId, JsonNode body) {
    requireAdmin();
    return HttpResponse.ofJson(syncRepository.merge(parseSourceId(sourceId), body));
  }

  /** Starts a sync run for the source, superseding its running run. */
  @Post("/sources/{source_id}/runs")
  @AuthorizeExpression(WRITE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse startSyncRun(@Param("source_id") String sourceId) {
    requireAdmin();
    return HttpResponse.ofJson(syncRepository.startRun(parseSourceId(sourceId)));
  }

  /**
   * Finishes a sync run. A run that can't finish, or a finish the fail-safe refuses, fails with
   * FAILED_PRECONDITION after the repository has committed the run's new state.
   */
  @Post("/sources/{source_id}/runs/{run_id}/finish")
  @AuthorizeExpression(WRITE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse finishSyncRun(
      @Param("source_id") String sourceId,
      @Param("run_id") String runId,
      @Param("force") Optional<Boolean> force) {
    requireAdmin();
    UUID id = parseSourceId(sourceId);
    SyncRepository.FinishResult result =
        syncRepository.finishRun(id, parseRunId(runId), force.orElse(false));
    if (result.refusal() != null) {
      throw new BaseException(ErrorCode.FAILED_PRECONDITION, result.refusal());
    }
    return HttpResponse.ofJson(result.run());
  }

  private void requireAdmin() {
    if (!isMetastoreAdmin()) throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
  }

  private KnowledgeSource withMaxMergeItems(KnowledgeSource source) {
    return source.maxMergeItems(maxMergeItems);
  }

  private static KnowledgeSource patchFor(KnowledgeSource body, Set<String> mask) {
    KnowledgeSource patch = new KnowledgeSource();
    if (mask.contains(DISPLAY_NAME)) {
      patch.setDisplayName(displayName(body.getDisplayName()));
    }
    if (mask.contains(DESCRIPTION)) {
      validateDescription(body.getDescription());
      patch.setDescription(body.getDescription());
    }
    return patch;
  }

  /** Parses the mask, which must name at least one updatable field. */
  private static Set<String> parseUpdateMask(Optional<String> updateMask) {
    String mask = updateMask.orElse("");
    if (mask.isBlank()) {
      throw invalid("update_mask must name at least one field");
    }
    Set<String> fields = new LinkedHashSet<>();
    for (String field : mask.split(",", -1)) {
      String name = field.trim();
      if (!UPDATABLE_FIELDS.contains(name)) {
        throw invalid(
            "update_mask field \""
                + name
                + "\" cannot be updated; the updatable fields are display_name and description");
      }
      fields.add(name);
    }
    return fields;
  }

  /** Returns the trimmed display name, which must be 1 to 200 characters. */
  private static String displayName(String displayName) {
    String trimmed = displayName == null ? "" : displayName.trim();
    if (trimmed.isEmpty() || TextUtils.utf16CodeUnitCount(trimmed) > MAX_DISPLAY_NAME_LENGTH) {
      throw invalid("display_name must be 1 to 200 characters");
    }
    return trimmed;
  }

  private static void validateDescription(String description) {
    if (description != null && TextUtils.utf16CodeUnitCount(description) > MAX_DESCRIPTION_LENGTH) {
      throw invalid("description must be at most 4096 characters");
    }
  }

  private static Optional<UUID> parseRequestId(Optional<String> requestId) {
    return requestId.map(
        id -> {
          try {
            return UUID.fromString(id);
          } catch (IllegalArgumentException e) {
            throw invalid("request_id must be a UUID: " + id);
          }
        });
  }

  /** A malformed id is reported as not found, the same as an unknown one. */
  private static UUID parseSourceId(String sourceId) {
    try {
      return UUID.fromString(sourceId);
    } catch (IllegalArgumentException e) {
      throw KnowledgeSourceRepository.notFound(sourceId);
    }
  }

  /** The run id in a path must be a string holding an integer. */
  private static long parseRunId(String runId) {
    try {
      return Long.parseLong(runId);
    } catch (NumberFormatException e) {
      throw invalid("run_id must be an integer: \"" + runId + "\"");
    }
  }

  private static BaseException invalid(String message) {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, message);
  }
}
