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
    name = "uc_knowledge_sync_keys",
    uniqueConstraints =
        @UniqueConstraint(
            name = "uq_sync_keys_source_external",
            columnNames = {"source_id", "external_id"}),
    indexes = {@Index(name = "idx_sync_keys_record", columnList = "record_id")})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class SyncKeyDAO {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "source_id", nullable = false)
  private UUID sourceId;

  @Column(name = "external_id", nullable = false, length = 512)
  private String externalId;

  @Column(name = "record_type", length = 8)
  private String recordType;

  @Column(name = "record_id")
  private UUID recordId;

  @Column(name = "content_hash", length = 64)
  private String contentHash;

  @jakarta.persistence.Transient private String sentPageRefs;
  @jakarta.persistence.Transient private String preRunPageSnapshot;

  @Column(name = "source_update_time")
  private Date sourceUpdateTime;

  @Column(name = "last_seen_run_id", nullable = false)
  private Long lastSeenRunId;

  @Column(name = "last_outcome", nullable = false, length = 16)
  private String lastOutcome;
}
