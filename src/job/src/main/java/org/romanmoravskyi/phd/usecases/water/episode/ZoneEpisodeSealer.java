package org.romanmoravskyi.phd.usecases.water.episode;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.romanmoravskyi.phd.usecases.water.level.ZoneBookEvent;
import org.romanmoravskyi.phd.usecases.water.level.ZoneLevelBook;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Sealing step for every zone episode. Parallelism 1; first input the router reports, second input the zone
 * book events. Derived from {@code EpisodeSealer} of the episode-seal job: the gate, the quiet interval,
 * {@code count-short} and the log are copied; the key is the episode key, every ready key is sealed in one pass,
 * and there is no alias, rollover or deferral.
 *
 * <p><b>Collect.</b> The book event {@code EPISODE_ENDED} gives c, the {@code changeSeq} that ended episode k; k
 * has documents only with {@code changeSeq} below c. A router report with {@code signal} at or above c therefore
 * holds the final count of k. The episode is complete when every router subtask has sent such a report;
 * {@code jobCount} is the sum of their counts of k. A report below c is not used for k.
 *
 * <p><b>Gate.</b> As copied: a completed checkpoint whose snapshot at the sealer ran after the report that
 * completed k and not before {@code refEnd + episode.seal.gate.offset.ms}. The report travelled ahead of the
 * router subtask's barrier, the sink writer flushes before the barrier, so completion means the store
 * acknowledged every document of k. Holds for aligned and unaligned checkpoints.
 *
 * <p><b>Seal.</b> Before {@code refEnd + episode.seal.quiet.ms}: count the index
 * {@code provenance-detailed-ep-<k>} by name; at least {@code jobCount}: {@code _meta} (contract 6.3 without
 * {@code sealedAt}), the write block, the merge to one segment, {@code _meta} with {@code sealedAt}, a
 * {@code seal} record. Short (a missing index counts 0): {@code count-short} and wait for the next checkpoint.
 * {@code jobCount} 0: an {@code empty} record, the index is not touched and the episode leaves the incident's
 * {@code episodes[]}.
 *
 * <p><b>Incidents.</b> Every book event rewrites the {@code water-incidents} document of its incident
 * (contract 7.7) and writes an {@code incident-write} record. A failed write fails the task; the replay rewrites
 * the document under the same id.
 *
 * <p><b>Assertion.</b> A report whose count of a complete episode differs from the count it completed with fails
 * the task with an {@code assert-fail} record.
 */
public class ZoneEpisodeSealer extends AbstractStreamOperator<Void>
        implements TwoInputStreamOperator<ZoneEpisodeReport, ZoneBookEvent, Void> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ZoneEpisodeSealer.class);

    public static final String UID = "zone-episode-sealer";

    static final String COLLECTING = "COLLECTING";
    static final String WAIT = "WAIT";
    static final String READY = "READY";
    static final String SEALED = "SEALED";
    static final String EMPTY = "EMPTY";

    static final String LOG_SEAL = "seal";
    static final String LOG_EMPTY = "empty";
    static final String LOG_COUNT_SHORT = "count-short";
    static final String LOG_ASSERT_FAIL = "assert-fail";

    private final String runId;
    private final String prefix;
    private final long windowSizeMs;
    private final long gateOffsetMs;
    private final long quietMs;
    private final ZoneEpisodeStore store;

    private transient ListState<SealerState> stateHandle;
    private transient SealerState st;
    /** checkpoint id -> {snapshot time, event number}; not checkpointed (a restored job needs new snapshots). */
    private transient TreeMap<Long, long[]> snapshots;
    private transient long events;
    private transient Counter sealsDone;

    public ZoneEpisodeSealer(ParameterTool p, ZoneEpisodeStore store) {
        this.runId = p.getRequired("run.id");
        this.prefix = p.get("episode.seal.index.prefix", EpisodeKeys.DETAILED_PREFIX);
        this.windowSizeMs = p.getInt("processing.windows.size.seconds") * 1000L;
        this.gateOffsetMs = p.getLong("episode.seal.gate.offset.ms", 2_000L);
        this.quietMs = p.getLong("episode.seal.quiet.ms", 55_000L);
        this.store = store;
    }

    // ---- state -------------------------------------------------------------------------------------------

    /** One ended zone episode. */
    public static class Track implements Serializable {
        private static final long serialVersionUID = 1L;
        public String episodeKey;
        public String zoneId;
        public int episodeSeq;
        public String incidentId;
        /** The changeSeq of {@code EPISODE_ENDED}. */
        public long endChangeSeq;
        public Long startedAt;
        public Long endedAt;
        public String closedBy;
        public String closedByLevel;
        public String closeReason;
        public String status = COLLECTING;
        public long jobCount;
        /** Count of the episode per router subtask, fixed when the episode became complete. */
        public HashMap<Integer, Long> subtaskCounts = new HashMap<>();
        /** Reference window end E (epoch ms): the latest report window end, moved on a requeue. */
        public long refEnd;
        public long notBefore;
        public long completeEvent;
        public long gateCheckpoint = -1;
        public long gateSnapshotAt;
        public int attempts;
        public long storeCount;

        public Track() {
        }
    }

    public static class SealerState implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Latest report per router subtask. */
        public HashMap<Integer, ZoneEpisodeReport> reports = new HashMap<>();
        public TreeMap<String, Track> tracks = new TreeMap<>();
        /** Copies of the incident documents with an episode or a state still in progress. */
        public HashMap<String, IncidentRecord> incidents = new HashMap<>();

        public SealerState() {
        }
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        stateHandle = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("zone-episode-sealer-state", SealerState.class));
        st = null;
        for (SealerState s : stateHandle.get()) {
            st = s;
        }
        if (st == null) {
            st = new SealerState();
        }
        // Events restart at 0: everything restored arrived before any snapshot taken from now on.
        for (Track t : st.tracks.values()) {
            t.completeEvent = 0;
        }
        snapshots = new TreeMap<>();
        events = 0;
    }

    @Override
    public void open() throws Exception {
        super.open();
        store.open();
        sealsDone = getRuntimeContext().getMetricGroup().counter("zoneEpisodeSeals");
        boolean replay = st.tracks.values().stream().anyMatch(t -> READY.equals(t.status));
        if (replay) {
            LOG.info("ZoneEpisodeSealer: restored with gated episodes, replaying the seal step");
            getProcessingTimeService().registerTimer(now(), t -> runSeals());
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        snapshots.put(context.getCheckpointId(), new long[]{now(), ++events});
        stateHandle.update(List.of(st));
    }

    @Override
    public void processWatermark(Watermark mark) {
        // not used
    }

    // ---- collect -----------------------------------------------------------------------------------------

    @Override
    public void processElement1(StreamRecord<ZoneEpisodeReport> element) throws Exception {
        ZoneEpisodeReport r = element.getValue();
        // demo: a later report repeats the final count of every complete episode; it must not change.
        for (Track t : st.tracks.values()) {
            if (COLLECTING.equals(t.status) || r.signal < t.endChangeSeq) {
                continue;
            }
            Long fixed = t.subtaskCounts.get(r.subtask);
            if (fixed != null && fixed != r.count(t.episodeKey)) {
                assertFail(t, "report of subtask " + r.subtask + " at signal " + r.signal + " counts "
                        + r.count(t.episodeKey) + " for " + t.episodeKey + ", completed with " + fixed);
            }
        }
        ZoneEpisodeReport previous = st.reports.get(r.subtask);
        if (previous == null || r.signal >= previous.signal) {
            st.reports.put(r.subtask, r);
        }
        completeReady();
    }

    /** Every collecting episode with a report at or above its end from every subtask becomes complete. */
    private void completeReady() throws Exception {
        for (Track t : new ArrayList<>(st.tracks.values())) {
            if (!COLLECTING.equals(t.status)) {
                continue;
            }
            int numSubtasks = -1;
            List<ZoneEpisodeReport> covering = new ArrayList<>();
            for (ZoneEpisodeReport r : st.reports.values()) {
                numSubtasks = r.numSubtasks;
                if (r.signal >= t.endChangeSeq) {
                    covering.add(r);
                }
            }
            if (numSubtasks < 0 || covering.size() < numSubtasks) {
                continue;
            }
            t.subtaskCounts.clear();
            for (ZoneEpisodeReport r : covering) {
                t.subtaskCounts.put(r.subtask, r.count(t.episodeKey));
            }
            t.jobCount = t.subtaskCounts.values().stream().mapToLong(Long::longValue).sum();
            t.refEnd = covering.stream().mapToLong(x -> x.windowEnd).max().orElse(0L);
            if (t.jobCount == 0) {
                empty(t);
                continue;
            }
            t.notBefore = t.refEnd + gateOffsetMs;
            t.completeEvent = ++events;
            t.status = WAIT;
            LOG.info("ZoneEpisodeSealer: episode {} complete, jobCount={}, E={}", t.episodeKey, t.jobCount, t.refEnd);
        }
    }

    private void empty(Track t) throws Exception {
        t.status = EMPTY;
        IncidentRecord incident = st.incidents.get(t.incidentId);
        if (incident != null && incident.getEpisodes().removeIf(e -> t.episodeKey.equals(e.getEpisodeKey()))) {
            incident.setUpdatedAt(now());
            writeIncident(incident);
        }
        emit(LOG_EMPTY, t, "-" + LOG_EMPTY + "-" + t.episodeKey);
        dropFinishedIncidents();
    }

    // ---- incidents (second input) ------------------------------------------------------------------------

    @Override
    public void processElement2(StreamRecord<ZoneBookEvent> element) throws Exception {
        ZoneBookEvent e = element.getValue();
        String id = e.getIncidentId();
        if (id == null) {
            LOG.warn("ZoneEpisodeSealer: book event {} without an incident, zone {}", e.getKind(), e.getZoneId());
            return;
        }
        IncidentRecord incident = st.incidents.get(id);
        if (incident == null) {
            incident = new IncidentRecord();
            incident.setIncidentId(id);
            incident.setZoneId(e.getZoneId());
            incident.setDistrictId(e.getDistrictId());
            incident.setIncidentSeq(e.getIncidentSeq() == null ? 0 : e.getIncidentSeq());
            incident.setStatus(IncidentRecord.STATUS_OPEN);
            incident.setCause(e.getCause());
            incident.setOpenedAt(e.getAt());
            if (!ZoneLevelBook.EVENT_INCIDENT_OPENED.equals(e.getKind())) {
                LOG.warn("ZoneEpisodeSealer: {} for incident {} not seen opened", e.getKind(), id);
            }
            st.incidents.put(id, incident);
        }
        switch (e.getKind()) {
            case ZoneLevelBook.EVENT_INCIDENT_OPENED -> {
                incident.setDistrictId(e.getDistrictId());
                incident.setCause(e.getCause());
                incident.setOpenedAt(e.getAt());
            }
            case ZoneLevelBook.EVENT_EPISODE_OPENED -> {
                if (incident.episode(e.getEpisodeKey()) == null) {
                    IncidentRecord.Episode ep = new IncidentRecord.Episode();
                    ep.setEpisodeKey(e.getEpisodeKey());
                    ep.setEpisodeSeq(e.getEpisodeSeq() == null ? 0 : e.getEpisodeSeq());
                    ep.setIndex(EpisodeKeys.index(prefix, e.getEpisodeKey()));
                    ep.setStartedAt(e.getAt());
                    incident.getEpisodes().add(ep);
                }
            }
            case ZoneLevelBook.EVENT_EPISODE_ENDED -> episodeEnded(incident, e);
            case ZoneLevelBook.EVENT_INCIDENT_DEFERRED -> incident.setDeferred(e.getDeferred());
            case ZoneLevelBook.EVENT_INCIDENT_CLOSED -> {
                incident.setStatus(IncidentRecord.STATUS_CLOSED);
                incident.setClosedAt(e.getAt());
                incident.setClosedBy(e.getClosedBy());
                incident.setCloseReason(e.getCloseReason());
            }
            default -> LOG.warn("ZoneEpisodeSealer: unknown book event kind {}", e.getKind());
        }
        incident.setUpdatedAt(e.getAt());
        incident.setChangeSeq(e.getChangeSeq());
        writeIncident(incident);
        completeReady();
        dropFinishedIncidents();
    }

    private void episodeEnded(IncidentRecord incident, ZoneBookEvent e) {
        IncidentRecord.Episode ep = incident.episode(e.getEpisodeKey());
        if (ep != null) {
            ep.setEndedAt(e.getAt());
            ep.setClosedBy(e.getClosedBy());
            ep.setClosedByLevel(e.getClosedByLevel());
        }
        if (st.tracks.containsKey(e.getEpisodeKey())) {
            return; // a replayed event
        }
        Track t = new Track();
        t.episodeKey = e.getEpisodeKey();
        t.zoneId = e.getZoneId();
        t.episodeSeq = e.getEpisodeSeq() == null ? 0 : e.getEpisodeSeq();
        t.incidentId = incident.getIncidentId();
        t.endChangeSeq = e.getChangeSeq();
        t.startedAt = ep == null ? null : ep.getStartedAt();
        t.endedAt = e.getAt();
        t.closedBy = e.getClosedBy();
        t.closedByLevel = e.getClosedByLevel();
        t.closeReason = e.getCloseReason();
        st.tracks.put(t.episodeKey, t);
    }

    private void writeIncident(IncidentRecord incident) throws Exception {
        store.putIncident(incident);
        Map<String, Object> doc = ZoneEpisodeBootstrap.record(runId, ZoneEpisodeBootstrap.LOG_INCIDENT_WRITE, null,
                incident.getZoneId(), incident.getIncidentId(), incident.getClosedBy(), null, null);
        doc.put("at", now());
        doc.put("status", incident.getStatus());
        doc.put("changeSeq", incident.getChangeSeq());
        ZoneEpisodeBootstrap.emit(store, runId + "-" + ZoneEpisodeBootstrap.LOG_INCIDENT_WRITE + "-"
                + incident.getIncidentId() + "-" + incident.getChangeSeq(), doc);
    }

    /** A closed incident leaves the state once none of its episodes still waits to be sealed. */
    private void dropFinishedIncidents() {
        st.incidents.values().removeIf(i -> IncidentRecord.STATUS_CLOSED.equals(i.getStatus())
                && i.getEpisodes().stream().allMatch(ep -> ep.getEndedAt() != null)
                && st.tracks.values().stream().noneMatch(t -> i.getIncidentId().equals(t.incidentId)
                && (COLLECTING.equals(t.status) || WAIT.equals(t.status) || READY.equals(t.status))));
    }

    // ---- gate (copied) -----------------------------------------------------------------------------------

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);
        long[] snap = snapshots.get(checkpointId);
        snapshots.headMap(checkpointId, true).clear();
        if (snap == null) {
            return;
        }
        boolean gated = false;
        for (Track t : st.tracks.values()) {
            if (WAIT.equals(t.status) && snap[1] > t.completeEvent && snap[0] >= t.notBefore) {
                t.status = READY;
                t.gateCheckpoint = checkpointId;
                t.gateSnapshotAt = snap[0];
                gated = true;
            }
        }
        if (gated) {
            // Act on the task thread through a timer, so an exception fails the task.
            getProcessingTimeService().registerTimer(now(), x -> runSeals());
        }
    }

    // ---- seal --------------------------------------------------------------------------------------------

    void runSeals() throws Exception {
        // demo: every ready key in one pass; the indices are independent, so there is no order to keep.
        for (Track t : new ArrayList<>(st.tracks.values())) {
            if (READY.equals(t.status)) {
                sealOne(t);
            }
        }
        dropFinishedIncidents();
    }

    private void sealOne(Track t) throws Exception {
        long start = now();
        if (start > t.refEnd + quietMs) {
            requeue(t, start, "quiet interval passed (now " + start + " > E " + t.refEnd + " + " + quietMs + ")");
            return;
        }
        String index = EpisodeKeys.index(prefix, t.episodeKey);
        // demo: count of the episode's own index by name; a missing index counts 0 and waits, it does not fail.
        long storeCount = store.countIndex(index);
        if (storeCount < t.jobCount) {
            t.storeCount = storeCount;
            emit(LOG_COUNT_SHORT, t, "-" + LOG_COUNT_SHORT + "-" + t.episodeKey + "-" + t.attempts);
            // Wait for the next completed checkpoint; E stays, so the quiet-interval rule still applies.
            t.attempts++;
            t.status = WAIT;
            t.notBefore = start;
            t.completeEvent = events;
            return;
        }
        t.storeCount = storeCount;
        Map<String, Object> meta = ZoneEpisodeBootstrap.indexMeta(t.zoneId, t.episodeSeq, t.episodeKey, t.incidentId,
                t.startedAt, t.endedAt, store.windowBounds(index), t.closedBy, t.closedByLevel, t.closeReason,
                t.jobCount, storeCount);
        store.putMeta(index, meta);
        store.blockWrites(index);
        store.forceMerge(index);
        // demo: sealedAt only after the merge returned; until then the catalog shows the index as sealing.
        store.putMeta(index, ZoneEpisodeBootstrap.withSealedAt(meta, now()));
        t.status = SEALED;
        sealsDone.inc();
        emit(LOG_SEAL, t, "-" + LOG_SEAL + "-" + t.episodeKey);
    }

    /** The quiet interval passed; wait for a checkpoint 2 s after the next window end and repeat. */
    private void requeue(Track t, long now, String why) {
        t.attempts++;
        t.status = WAIT;
        t.refEnd = windowEndAt(now);
        t.notBefore = t.refEnd + gateOffsetMs;
        t.completeEvent = events;
        // demo: the requeue goes to the task log only; the seal log keeps the record types of contract 5.7.
        LOG.info("ZoneEpisodeSealer: requeue {} ({}), new E {}", t.episodeKey, why, t.refEnd);
    }

    private void assertFail(Track t, String detail) {
        Map<String, Object> doc = ZoneEpisodeBootstrap.record(runId, LOG_ASSERT_FAIL, t.episodeKey, t.zoneId,
                t.incidentId, t.closedBy, t.jobCount, null);
        doc.put("at", now());
        doc.put("source", "sealer");
        doc.put("detail", detail);
        ZoneEpisodeBootstrap.emit(store, runId + "-" + LOG_ASSERT_FAIL + "-" + t.episodeKey + "-" + now(), doc);
        throw new IllegalStateException("Episode-seal in-job assertion failed: " + detail);
    }

    private void emit(String type, Track t, String idSuffix) {
        Map<String, Object> doc = ZoneEpisodeBootstrap.record(runId, type, t.episodeKey, t.zoneId, t.incidentId,
                t.closedBy, t.jobCount, LOG_EMPTY.equals(type) ? null : t.storeCount);
        doc.put("at", now());
        doc.put("refEnd", t.refEnd);
        doc.put("checkpointId", t.gateCheckpoint);
        doc.put("attempts", t.attempts);
        ZoneEpisodeBootstrap.emit(store, runId + idSuffix, doc);
    }

    private long now() {
        return getProcessingTimeService().getCurrentProcessingTime();
    }

    long windowEndAt(long time) {
        return TimeWindow.getWindowStartWithOffset(time, 0L, windowSizeMs) + windowSizeMs;
    }

    /** Test access. */
    SealerState state() {
        return st;
    }
}
