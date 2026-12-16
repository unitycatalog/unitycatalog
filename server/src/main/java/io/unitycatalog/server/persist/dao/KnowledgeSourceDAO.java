package io.unitycatalog.server.persist.dao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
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
    name = "uc_knowledge_sources",
    uniqueConstraints =
        @UniqueConstraint(
            name = "uq_knowledge_sources_request",
            columnNames = {"create_request_id"}))
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class KnowledgeSourceDAO implements UuidEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "display_name", nullable = false, length = 200)
  private String displayName;

  @Column(name = "description", length = 4096)
  private String description;

  @jakarta.persistence.Transient private UUID domainId;
  @jakarta.persistence.Transient private String origin;
  @jakarta.persistence.Transient private String initialState;
  @jakarta.persistence.Transient private String ownerId;

  @Column(name = "create_request_id")
  private UUID createRequestId;

  @Column(name = "create_requester", length = 255)
  private String createRequester;

  @Column(name = "create_time", nullable = false)
  private Date createTime;

  @Column(name = "update_time", nullable = false)
  private Date updateTime;
}
