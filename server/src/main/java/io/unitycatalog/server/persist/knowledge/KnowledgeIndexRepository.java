package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.persist.dao.KnowledgeTermDAO;
import io.unitycatalog.server.persist.dao.PageAssetLinkDAO;
import io.unitycatalog.server.persist.dao.PageDAO;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.service.knowledge.KnowledgeTokenizer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.hibernate.Session;

/**
 * Transaction-scoped operations on knowledge index rows. The deletes are bulk HQL, which bypasses
 * the session: an entity already loaded in the session stays there after its row is deleted, so
 * don't use it afterwards.
 */
public class KnowledgeIndexRepository {
  /** Deletes the record's search terms. */
  public void removeRecord(Session session, UUID recordId) {
    session
        .createMutationQuery("delete from KnowledgeTermDAO where recordId = :recordId")
        .setParameter("recordId", recordId)
        .executeUpdate();
  }

  /** Deletes the snippet row, its links and its search terms. */
  public void deleteSnippet(Session session, UUID snippetId) {
    removeRecord(session, snippetId);
    session
        .createMutationQuery("delete from SnippetAssetLinkDAO where snippetId = :snippetId")
        .setParameter("snippetId", snippetId)
        .executeUpdate();
    session
        .createMutationQuery("delete from SnippetDAO where id = :snippetId")
        .setParameter("snippetId", snippetId)
        .executeUpdate();
  }

  /** Deletes a page and its links and search terms. */
  public void deletePage(Session session, UUID pageId) {
    removeRecord(session, pageId);
    session
        .createMutationQuery("delete from PageAssetLinkDAO where pageId = :pageId")
        .setParameter("pageId", pageId)
        .executeUpdate();
    session
        .createMutationQuery("delete from PageDAO where id = :pageId")
        .setParameter("pageId", pageId)
        .executeUpdate();
  }

  /** Writes a page's searchable content, including drafts. */
  public void indexPage(
      Session session, PageDAO page, List<PageAssetLinkDAO> links, Map<UUID, String> assetNames) {
    UUID id = page.getId();
    index(session, "PAGE", id, "title", List.of(page.getDisplayName()));
    index(session, "PAGE", id, "synonyms", SnippetRows.readList(page.getSynonymsJson()));
    if (page.getDescription() != null) {
      index(session, "PAGE", id, "description", List.of(page.getDescription()));
    }
    List<String> names =
        new ArrayList<>(
            links.stream()
                .filter(link -> "ASSET_TYPE_UC_TABLE".equals(link.getAssetType()))
                .map(PageAssetLinkDAO::getAssetUuid)
                .filter(Objects::nonNull)
                .distinct()
                .map(assetNames::get)
                .filter(Objects::nonNull)
                .toList());
    if ("ASSET_TYPE_UC_TABLE".equals(page.getMappingType()) && page.getMappingUuid() != null) {
      String mappingName = assetNames.get(page.getMappingUuid());
      if (mappingName != null) names.add(mappingName);
      if (page.getPageColumn() != null) names.add(page.getPageColumn());
    }
    index(session, "PAGE", id, "asset", names);
    if (page.getBody() != null) index(session, "PAGE", id, "body", List.of(page.getBody()));
  }

  /**
   * Writes the snippet's search terms: one row per field and distinct term, with the term's
   * frequency and the field's length in terms. The fields are title, synonyms, linked asset names,
   * and body. External URLs are never indexed.
   *
   * @param assetNames the full names of the linked Unity Catalog assets, by UUID
   */
  public void indexSnippet(
      Session session,
      SnippetDAO snippet,
      List<SnippetAssetLinkDAO> links,
      Map<UUID, String> assetNames) {
    UUID id = snippet.getId();
    index(session, id, "title", List.of(snippet.getDisplayName()));
    index(session, id, "synonyms", SnippetRows.readList(snippet.getSynonymsJson()));
    List<String> names =
        links.stream()
            .map(SnippetAssetLinkDAO::getAssetUuid)
            .filter(Objects::nonNull)
            .distinct()
            .map(assetNames::get)
            .filter(Objects::nonNull)
            .toList();
    index(session, id, "asset", names);
    if (snippet.getBody() != null) {
      index(session, id, "body", List.of(snippet.getBody()));
    }
  }

  private static void index(Session session, UUID recordId, String field, List<String> texts) {
    index(session, SnippetRows.RECORD_TYPE, recordId, field, texts);
  }

  private static void index(
      Session session, String recordType, UUID recordId, String field, List<String> texts) {
    List<String> terms = new ArrayList<>();
    texts.forEach(text -> terms.addAll(KnowledgeTokenizer.tokens(text)));
    Map<String, Integer> frequencies = new LinkedHashMap<>();
    terms.forEach(term -> frequencies.merge(term, 1, Integer::sum));
    frequencies.forEach(
        (term, frequency) ->
            session.persist(
                KnowledgeTermDAO.builder()
                    .id(UUID.randomUUID())
                    .recordType(recordType)
                    .recordId(recordId)
                    .field(field)
                    .term(term)
                    .tf(frequency)
                    .fieldLength(terms.size())
                    .build()));
  }
}
