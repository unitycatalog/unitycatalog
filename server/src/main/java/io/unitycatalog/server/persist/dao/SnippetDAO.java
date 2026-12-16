package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import java.util.Date;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(
    name = "uc_snippets",
    indexes = {
      @Index(name = "idx_snippets_source", columnList = "source_id"),
      @Index(name = "idx_snippets_create_time", columnList = "create_time")
    })
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class SnippetDAO {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "source_id", nullable = false)
  private UUID sourceId;

  @Column(name = "external_id", nullable = false, length = 512)
  private String externalId;

  @jakarta.persistence.Transient private String kind;
  @jakarta.persistence.Transient private String headline;

  @Column(name = "display_name", length = 200)
  private String displayName;

  @Column(name = "body", length = 16777215)
  private String body;

  @Column(name = "synonyms_json", length = 16777215)
  private String synonymsJson;

  @jakarta.persistence.Transient private String tagsJson;
  @jakarta.persistence.Transient private String sqlJson;
  @jakarta.persistence.Transient private String joinJson;
  @jakarta.persistence.Transient private Double confidence;
  @jakarta.persistence.Transient private String origin;

  @Column(name = "content_hash", nullable = false, length = 64)
  private String contentHash;

  @Column(name = "source_update_time")
  private Date sourceUpdateTime;

  @jakarta.persistence.Transient private String creatorId;

  @Column(name = "create_time", nullable = false)
  private Date createTime;
}
