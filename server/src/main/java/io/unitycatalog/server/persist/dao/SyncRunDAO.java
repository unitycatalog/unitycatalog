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
    name = "uc_knowledge_sync_runs",
    uniqueConstraints =
        @UniqueConstraint(
            name = "uq_sync_runs_source_run",
            columnNames = {"source_id", "run_id"}))
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Builder
public class SyncRunDAO implements UuidEntity {
  @Id
  @Column(name = "id", nullable = false)
  private UUID id;

  @Column(name = "source_id", nullable = false)
  private UUID sourceId;

  @Column(name = "run_id", nullable = false)
  private Long runId;

  @Column(name = "state", nullable = false, length = 16)
  private String state;

  @Column(name = "created_count", nullable = false)
  private Long createdCount;

  @Column(name = "replaced_count", nullable = false)
  private Long replacedCount;

  @Column(name = "unchanged_count", nullable = false)
  private Long unchangedCount;

  @Column(name = "failed_count", nullable = false)
  private Long failedCount;

  @Column(name = "dropped_count", nullable = false)
  private Long droppedCount;

  @Column(name = "create_time", nullable = false)
  private Date createTime;

  @Column(name = "last_merge_time")
  private Date lastMergeTime;

  @jakarta.persistence.Transient private String finishFailuresJson;

  @Column(name = "finish_time")
  private Date finishTime;
}
