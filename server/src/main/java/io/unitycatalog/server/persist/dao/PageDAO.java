package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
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
    name = "uc_pages",
    indexes = {
      @Index(name = "idx_pages_domain", columnList = "domain_id"),
      @Index(name = "idx_pages_applies_to", columnList = "applies_to"),
      @Index(name = "idx_pages_origin", columnList = "origin"),
      @Index(name = "idx_pages_destination", columnList = "destination"),
      @Index(name = "idx_pages_mapping_uuid", columnList = "mapping_uuid")
    },
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uq_pages_request",
          columnNames = {"create_request_id"}),
      @UniqueConstraint(
          name = "uq_pages_published_name",
          columnNames = {"domain_id", "published_display_name"})
    })
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class PageDAO {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "domain_id", nullable = false)
  private UUID domainId;

  @Column(name = "display_name", nullable = false, length = 200)
  private String displayName;

  @Column(name = "published_display_name", length = 280)
  private String publishedDisplayName;

  @jakarta.persistence.Transient private String reservedKey;
  @jakarta.persistence.Transient private Long reservingRunId;

  @Column(name = "body", length = 16777215)
  private String body;

  @Column(name = "synonyms_json", length = 16777215)
  private String synonymsJson;

  @Column(name = "description", length = 4096)
  private String description;

  @Column(name = "state", nullable = false, length = 16)
  private String state;

  @Builder.Default
  @org.hibernate.annotations.ColumnDefault("'DEFAULT'")
  @Column(name = "page_type", nullable = false, length = 16)
  private String pageType = "DEFAULT";

  @jakarta.persistence.Transient private Integer pendingRefs;

  @Column(name = "datatype", length = 16)
  private String datatype;

  @Column(name = "applies_to")
  private UUID appliesTo;

  @Column(name = "mapping_type", length = 32)
  private String mappingType;

  @Column(name = "mapping_uuid")
  private UUID mappingUuid;

  @Column(name = "page_column", length = 255)
  private String pageColumn;

  @Column(name = "origin")
  private UUID origin;

  @Column(name = "destination")
  private UUID destination;

  @Column(name = "cardinality", length = 16)
  private String cardinality;

  @Column(name = "axioms", length = 16777215)
  private String axioms;

  @Column(name = "owner_id", length = 255)
  private String ownerId;

  @jakarta.persistence.Transient private UUID sourceId;

  @Column(name = "create_request_id")
  private UUID createRequestId;

  @Column(name = "create_requester", length = 255)
  private String createRequester;

  @Column(name = "create_time", nullable = false)
  private Date createTime;

  @Column(name = "update_time", nullable = false)
  private Date updateTime;
}
