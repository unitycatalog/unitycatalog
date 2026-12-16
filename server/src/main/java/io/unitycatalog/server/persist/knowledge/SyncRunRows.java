package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.model.SyncRun;
import io.unitycatalog.server.model.SyncRunState;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.service.knowledge.KnowledgeTimes;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.hibernate.Session;

/** Reads sync run rows as their API model. */
final class SyncRunRows {
  static final String NAME_PREFIX = "sources/";

  private SyncRunRows() {}

  static String name(UUID sourceId, long runId) {
    return NAME_PREFIX + sourceId + "/runs/" + runId;
  }

  static SyncRun toSyncRun(UUID sourceId, SyncRunDAO run) {
    return new SyncRun()
        .name(name(sourceId, run.getRunId()))
        .runId(String.valueOf(run.getRunId()))
        .state(SyncRunState.fromValue(run.getState()))
        .createdCount(Math.toIntExact(run.getCreatedCount()))
        .replacedCount(Math.toIntExact(run.getReplacedCount()))
        .unchangedCount(Math.toIntExact(run.getUnchangedCount()))
        .failedCount(Math.toIntExact(run.getFailedCount()))
        .droppedCount(Math.toIntExact(run.getDroppedCount()))
        .createTime(KnowledgeTimes.format(run.getCreateTime()))
        .finishTime(
            run.getFinishTime() == null ? null : KnowledgeTimes.format(run.getFinishTime()));
  }

  /**
   * The run with the highest run_id of each source, in one query. A source without runs has no
   * entry.
   */
  static Map<UUID, SyncRun> latestRuns(Session session, Collection<UUID> sourceIds) {
    Map<UUID, SyncRun> latest = new HashMap<>();
    if (sourceIds.isEmpty()) {
      return latest;
    }
    List<SyncRunDAO> runs =
        session
            .createSelectionQuery(
                "from SyncRunDAO r where r.sourceId in :sourceIds and r.runId ="
                    + " (select max(m.runId) from SyncRunDAO m where m.sourceId = r.sourceId)",
                SyncRunDAO.class)
            .setParameter("sourceIds", sourceIds)
            .getResultList();
    for (SyncRunDAO run : runs) {
      latest.put(run.getSourceId(), toSyncRun(run.getSourceId(), run));
    }
    return latest;
  }
}
