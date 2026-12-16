package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.persist.dao.KnowledgeTermDAO;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.persist.knowledge.KnowledgeIndexRepository;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;

public class KnowledgeStorageTest extends BaseServerTest {
  @Test
  void snippet_round_trip() {
    UUID id = UUID.randomUUID();
    SnippetDAO snippet = snippet(id);
    List<SnippetAssetLinkDAO> links = links(id);
    List<KnowledgeTermDAO> terms = terms(id);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      var tx = session.beginTransaction();
      session.persist(snippet);
      links.forEach(session::persist);
      terms.forEach(session::persist);
      tx.commit();
    }
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.find(SnippetDAO.class, id)).usingRecursiveComparison().isEqualTo(snippet);
      assertThat(session.createQuery("from SnippetAssetLinkDAO", SnippetAssetLinkDAO.class).list())
          .containsExactlyInAnyOrderElementsOf(links);
      assertThat(session.createQuery("from KnowledgeTermDAO", KnowledgeTermDAO.class).list())
          .containsExactlyInAnyOrderElementsOf(terms);
    }
  }

  @Test
  void delete_cascade_helper() throws Exception {
    UUID deleted = UUID.randomUUID();
    UUID kept = UUID.randomUUID();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      var tx = session.beginTransaction();
      session.persist(snippet(deleted));
      session.persist(snippet(kept));
      links(deleted).forEach(session::persist);
      links(kept).forEach(session::persist);
      terms(deleted).forEach(session::persist);
      terms(kept).forEach(session::persist);
      tx.commit();
    }
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      var tx = session.beginTransaction();
      new KnowledgeIndexRepository().deleteSnippet(session, deleted);
      tx.commit();
    }
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.find(SnippetDAO.class, deleted)).isNull();
      assertThat(session.find(SnippetDAO.class, kept)).isNotNull();
      assertThat(session.createQuery("from SnippetAssetLinkDAO", SnippetAssetLinkDAO.class).list())
          .extracting(SnippetAssetLinkDAO::getSnippetId)
          .containsOnly(kept)
          .hasSize(3);
      assertThat(session.createQuery("from KnowledgeTermDAO", KnowledgeTermDAO.class).list())
          .extracting(KnowledgeTermDAO::getRecordId)
          .containsOnly(kept)
          .hasSize(2);
    }
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      var tx = session.beginTransaction();
      new KnowledgeIndexRepository().removeRecord(session, kept);
      tx.commit();
    }
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.find(SnippetDAO.class, kept)).isNotNull();
      assertThat(session.createQuery("from SnippetAssetLinkDAO", SnippetAssetLinkDAO.class).list())
          .hasSize(3);
      assertThat(session.createQuery("from KnowledgeTermDAO", KnowledgeTermDAO.class).list())
          .isEmpty();
    }
  }

  private static SnippetDAO snippet(UUID id) {
    return SnippetDAO.builder()
        .id(id)
        .sourceId(UUID.randomUUID())
        .externalId("external/123")
        .displayName("Résumé 東京")
        .body("x".repeat(32 * 1024))
        .synonymsJson("[\"synonym\"]")
        .contentHash("f".repeat(64))
        .sourceUpdateTime(new Timestamp(1700000000000L))
        .createTime(new Timestamp(1700000001000L))
        .build();
  }

  private static List<SnippetAssetLinkDAO> links(UUID id) {
    List<SnippetAssetLinkDAO> result = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      result.add(
          SnippetAssetLinkDAO.builder()
              .id(UUID.randomUUID())
              .snippetId(id)
              .position(i)
              .category("INPUT")
              .assetType("TABLE")
              .assetScopeId("scope")
              .assetUuid(UUID.randomUUID())
              .assetUrl("https://example.org/" + i)
              .build());
    }
    return result;
  }

  private static List<KnowledgeTermDAO> terms(UUID id) {
    return List.of(
        KnowledgeTermDAO.builder()
            .id(UUID.randomUUID())
            .recordType("SNIPPET")
            .recordId(id)
            .field("HEADLINE")
            .term("résumé")
            .tf(2)
            .fieldLength(3)
            .build(),
        KnowledgeTermDAO.builder()
            .id(UUID.randomUUID())
            .recordType("SNIPPET")
            .recordId(id)
            .field("BODY")
            .term("sample")
            .tf(1)
            .fieldLength(10)
            .build());
  }
}
