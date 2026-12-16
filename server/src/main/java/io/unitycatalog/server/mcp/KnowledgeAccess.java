package io.unitycatalog.server.mcp;

import java.util.List;
import java.util.Map;

/** Model-independent operations required by the ontology tools. */
interface KnowledgeAccess {
  record LinkRef(String category, String assetType, String assetId, String assetScopeId) {}

  record DomainSummary(String name, String tagKey, String subtitle, String description) {}

  record DomainPage(List<DomainSummary> domains, String nextPageToken) {}

  record SearchPage(List<SearchHit> results, boolean partial) {}

  sealed interface SearchHit permits SnippetHit, PageHit {}

  record SnippetHit(
      String id,
      String title,
      List<String> domains,
      String body,
      List<String> synonyms,
      String source,
      List<LinkRef> links)
      implements SearchHit {}

  record PageHit(
      String id,
      String title,
      List<String> domains,
      String description,
      List<String> synonyms,
      String state,
      String pageType)
      implements SearchHit {}

  record PageDetail(
      String name,
      String domain,
      String displayName,
      String body,
      String description,
      List<String> synonyms,
      String state,
      String pageType,
      List<String> ownerIds,
      Map<String, Object> typedFields,
      List<LinkRef> assetLinks) {}

  record Column(String name, String type, String comment) {}

  record Tag(String key, String value) {}

  record Child(String name, String fullName, String type, String comment) {}

  record AssetDetail(
      String fullName,
      String tableType,
      String comment,
      List<Column> columns,
      List<Tag> tags,
      List<String> domains,
      List<Child> children,
      Integer nextPageOffset) {}

  record CreateLink(String assetType, String assetId, String category) {}

  record CreatePage(
      String title,
      String content,
      String domain,
      String description,
      List<String> synonyms,
      List<CreateLink> linkedAssets,
      String requestId) {}

  record LinkError(int index, String assetId, String message) {}

  record CreateResult(
      String name,
      String displayName,
      String state,
      String domain,
      List<LinkError> assetLinkErrors) {}

  record Citation(String id, String kind, int rank, Double usefulnessScore, String category) {}

  record Rating(String id, String kind, String rating, String reason) {}

  record Feedback(
      String userQuestion,
      String searchQuery,
      List<Citation> citations,
      List<Rating> feedback,
      String outcome) {}

  enum FailureKind {
    NOT_FOUND,
    CLIENT,
    INTERNAL
  }

  record Failure(FailureKind kind, String message) {}

  Failure classifyFailure(RuntimeException error);

  void recordCallerRole();

  SearchPage search(String query, int maxResults);

  PageDetail page(String id);

  AssetDetail asset(String type, String id, int offset, int size);

  CreateResult createPage(CreatePage input);

  void feedback(Feedback input);

  DomainPage listDomains(String token, int size);
}
