package org.romanmoravskyi.phd.usecases.water.episode;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Zone episode router. Derived from {@code EpisodeRouterOperator} of the episode-seal job: the drain (signal,
 * timer at the end of the open window, re-arm on restore) is copied; the target, the count and the report are
 * by episode key.
 *
 * <p>It is chained to the zone window ({@link ChainingStrategy#ALWAYS}) and the provenance sink writer chains to
 * it, so the window fire, the routing and the hand-over to the sink writer run in one call on the task thread.
 *
 * <p><b>Routing.</b> A {@code DETAILED} document goes to {@code <episode.seal.index.prefix><episodeKey>}
 * ({@code provenance-detailed-ep-z017-0003}) with {@code _id} = its {@code docId}, and counts for its episode
 * key. {@code CONTEXT} and {@code SUMMARY} go to {@code provenance-summary-write}. {@code NONE} writes nothing.
 *
 * <p><b>Drain.</b> The stamp emits {@code Watermark(changeSeq)} after each change, and every reading carries the
 * {@code changeSeq} in force when it was stamped. A reading with {@code changeSeq} below n reaches the window
 * before the signal n, and the window passes the signal on as the minimum over its input channels. Those windows
 * are processing-time windows, so they end at or before E, the end of the window open when the signal reaches
 * this operator. The router registers a timer at E; the window timers of the same windows are at E - 1 and fire
 * first. At the timer every document with {@code changeSeq} below n has passed into the sink writer, and the
 * router emits one {@link ZoneEpisodeReport} on {@link #REPORTS} with {@code signal} = n and the counts of every
 * episode key it has seen since its state started.
 *
 * <p><b>In-job assertion.</b> A document with {@code changeSeq} below a released signal means the drain argument
 * failed; the operator throws, which fails the task.
 *
 * <p><b>Restart.</b> Counts, the released signal and the pending releases are operator state. On restore every
 * pending release is re-armed at the end of the window open at restore.
 */
public class ZoneEpisodeRouter extends AbstractStreamOperator<StorageDocument>
        implements OneInputStreamOperator<ProvenanceDocument, StorageDocument> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ZoneEpisodeRouter.class);

    public static final String UID = "zone-episode-router";

    public static final OutputTag<ZoneEpisodeReport> REPORTS =
            new OutputTag<>("zone-episode-reports", TypeInformation.of(ZoneEpisodeReport.class));

    private final String prefix;
    private final String summaryAlias;
    private final long windowSizeMs;

    private transient Counter detailedDocs;
    private transient Counter summaryDocs;
    private transient Counter reportsEmitted;

    private transient ListState<RouterState> stateHandle;
    private transient RouterState st;

    public ZoneEpisodeRouter(ParameterTool parameters) {
        this.prefix = parameters.get("episode.seal.index.prefix", EpisodeKeys.DETAILED_PREFIX);
        this.summaryAlias = parameters.get("sink.opensearch.provenance.summary.alias", "provenance-summary-write");
        this.windowSizeMs = parameters.getInt("processing.windows.size.seconds") * 1000L;
        this.chainingStrategy = ChainingStrategy.ALWAYS;
    }

    // ---- state -------------------------------------------------------------------------------------------

    /** Operator state of one router subtask. */
    public static class RouterState implements Serializable {
        private static final long serialVersionUID = 1L;
        /** Every document with a lower {@code changeSeq} has been released. */
        public long releasedUpTo = 0L;
        /** Highest drain signal seen. */
        public long lastSignal = Long.MIN_VALUE;
        /** Detailed documents emitted per episode key since the state started. */
        public HashMap<String, Long> counts = new HashMap<>();
        /** Pending releases: window end (epoch ms) -> highest signal to release there. */
        public TreeMap<Long, Long> pending = new TreeMap<>();

        public RouterState() {
        }
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        stateHandle = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("zone-episode-router-state", RouterState.class));
        st = null;
        for (RouterState s : stateHandle.get()) {
            st = s;
        }
        if (st == null) {
            st = new RouterState();
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        stateHandle.update(List.of(st));
    }

    @Override
    public void open() throws Exception {
        super.open();
        detailedDocs = getRuntimeContext().getMetricGroup().counter("zoneEpisodeDetailedDocs");
        summaryDocs = getRuntimeContext().getMetricGroup().counter("zoneEpisodeSummaryDocs");
        reportsEmitted = getRuntimeContext().getMetricGroup().counter("zoneEpisodeReports");

        if (!st.pending.isEmpty()) {
            // Re-arm every pending release at the end of the window open at restore.
            long now = getProcessingTimeService().getCurrentProcessingTime();
            long end = windowEndAt(now);
            long maxSignal = st.pending.values().stream().mapToLong(Long::longValue).max().orElse(Long.MIN_VALUE);
            st.pending.clear();
            st.pending.put(end, maxSignal);
            getProcessingTimeService().registerTimer(end, this::onRelease);
            LOG.info("ZoneEpisodeRouter {}: restored with a pending release up to signal {}, re-armed at {}",
                    subtask(), maxSignal, end);
        }
    }

    // ---- drain (copied from EpisodeRouterOperator) -------------------------------------------------------

    @Override
    public void processWatermark(Watermark mark) {
        long signal = mark.getTimestamp();
        if (signal <= st.lastSignal) {
            return;
        }
        st.lastSignal = signal;
        if (signal <= st.releasedUpTo) {
            return; // nothing below it is unreleased
        }
        long now = getProcessingTimeService().getCurrentProcessingTime();
        long end = windowEndAt(now);
        Long previous = st.pending.get(end);
        st.pending.put(end, previous == null ? signal : Math.max(previous, signal));
        if (previous == null) {
            getProcessingTimeService().registerTimer(end, this::onRelease);
        }
        LOG.info("ZoneEpisodeRouter {}: drain signal {} at {}, release at window end {}", subtask(), signal, now, end);
        // The signal is not forwarded: nothing downstream uses watermarks.
    }

    @Override
    public void processWatermarkStatus(WatermarkStatus watermarkStatus) {
        // not forwarded
    }

    private void onRelease(long timerTime) {
        long upTo = Long.MIN_VALUE;
        long releaseEnd = timerTime;
        while (!st.pending.isEmpty() && st.pending.firstKey() <= timerTime) {
            Map.Entry<Long, Long> e = st.pending.pollFirstEntry();
            upTo = Math.max(upTo, e.getValue());
            releaseEnd = e.getKey();
        }
        if (upTo == Long.MIN_VALUE || upTo <= st.releasedUpTo) {
            return;
        }
        long now = getProcessingTimeService().getCurrentProcessingTime();
        int p = getRuntimeContext().getNumberOfParallelSubtasks();
        // demo: one accumulated report per release instead of one summary per ended episode; the router knows the
        // demo: signal, not which episode ended at it. The counts stay: a later report repeats them.
        ZoneEpisodeReport report = new ZoneEpisodeReport(subtask(), p, upTo, releaseEnd, now, new HashMap<>(st.counts));
        output.collect(REPORTS, new StreamRecord<>(report, releaseEnd));
        reportsEmitted.inc();
        LOG.info("ZoneEpisodeRouter {}: released {}", subtask(), report);
        st.releasedUpTo = upTo;
    }

    long windowEndAt(long time) {
        return TimeWindow.getWindowStartWithOffset(time, 0L, windowSizeMs) + windowSizeMs;
    }

    private int subtask() {
        return getRuntimeContext().getIndexOfThisSubtask();
    }

    // ---- routing -----------------------------------------------------------------------------------------

    @Override
    public void processElement(StreamRecord<ProvenanceDocument> element) {
        ProvenanceDocument doc = element.getValue();

        // demo: the drain bound is a changeSeq, not an episode number.
        if (doc.getChangeSeq() < st.releasedUpTo) {
            String detail = "document with changeSeq " + doc.getChangeSeq() + " after the release of signal "
                    + st.releasedUpTo + ": docId=" + doc.getDocId() + " level=" + doc.getLevel();
            LOG.error("EPISODE-SEAL {\"type\":\"assert-fail\",\"source\":\"router\",\"subtask\":{},\"detail\":\"{}\"}",
                    subtask(), detail);
            throw new IllegalStateException("Episode-seal in-job assertion failed: " + detail);
        }

        String level = doc.getLevel();
        if (WaterLevel.DETAILED.name().equals(level)) {
            String key = doc.getEpisodeKey();
            if (key == null) {
                throw new IllegalStateException("Detailed document without an episode key: docId=" + doc.getDocId());
            }
            output.collect(new StreamRecord<>(new StorageDocument(EpisodeKeys.index(prefix, key), doc.getDocId(),
                    doc.getSource())));
            st.counts.merge(key, 1L, Long::sum);
            detailedDocs.inc();
        } else if (WaterLevel.CONTEXT.name().equals(level) || WaterLevel.SUMMARY.name().equals(level)) {
            output.collect(new StreamRecord<>(new StorageDocument(summaryAlias, doc.getDocId(), doc.getSource())));
            summaryDocs.inc();
        }
        // NONE (or no level) writes nothing.
    }

    /** Test access. */
    RouterState state() {
        return st;
    }
}
