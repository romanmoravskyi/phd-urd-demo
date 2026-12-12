package org.romanmoravskyi.phd.usecases.water.level;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The zone level stamp, before {@code keyBy(zoneId)}. Derived from the episode control operator of the episode-seal
 * job ({@code episodeseal/operator/EpisodeControlOperator}): a two-input operator wired by
 * {@code connect(plans.broadcast()).transform(...)}, because only an operator can emit a watermark.
 *
 * <p><b>Input 1</b>: the readings. A reading of a zone in the plan gets that zone's level, episode key, episode
 * number and incident; any other reading gets the default level of the plan, no key, 0 and no incident. Every
 * reading gets the change number of the plan.
 *
 * <p><b>Input 2</b>: the plans of the combining node, broadcast to every subtask. The plan lives in broadcast
 * operator state as JSON (levels as codes, never ordinals). Before the first plan the initial plan of the book is in
 * force: every zone CONTEXT, change number 0. Every plan emits {@code Watermark(changeSeq)}: the drain signal. A
 * heartbeat re-sends the current number; Flink drops a watermark that does not advance, and the re-send restores the
 * per-channel watermarks after a restore, which Flink does not checkpoint.
 *
 * <p>Upstream watermarks and watermark statuses are swallowed, as in the source operator.
 */
// demo: derived from EpisodeControlOperator; the level and episode number become a zone plan, the drain signal is
// demo: the change number of the plan.
public class ZoneLevelStampOperator<T extends ZoneStamped> extends AbstractStreamOperator<T>
        implements TwoInputStreamOperator<T, ZoneLevelPlan, T> {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(ZoneLevelStampOperator.class);

    /** The uid and name of the stamp vertex (contract 9.1). */
    public static final String UID = "zone-level-stamp";

    // demo: one key with the plan as JSON, instead of the episode number and the level ordinal.
    static final String KEY_PLAN = "plan";

    public static final MapStateDescriptor<String, String> STATE_DESCRIPTOR =
            new MapStateDescriptor<>("zoneLevelPlan", Types.STRING, Types.STRING);

    private static final ObjectMapper JSON = new ObjectMapper();

    private transient BroadcastState<String, String> state;
    private transient ZoneLevelPlan plan;
    private transient WaterLevel defaultLevel;

    // Chaining strategy stays HEAD (the AbstractStreamOperator default), as in the source operator, so this stays its
    // own pre-shuffle vertex.

    @Override
    public void setup(StreamTask<?, ?> containingTask, StreamConfig config, Output<StreamRecord<T>> output) {
        super.setup(containingTask, config, new NoWatermarkStatusOutput<>(output));
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        state = context.getOperatorStateStore().getBroadcastState(STATE_DESCRIPTOR);
        // demo: the plan, or the initial plan of the book, instead of the episode number and the level.
        String json = state.get(KEY_PLAN);
        use(json != null ? JSON.readValue(json, ZoneLevelPlan.class) : ZoneLevelBook.initialPlan());
        LOG.info("ZoneLevelStampOperator {}: restored={}, changeSeq={}, ceiling={}",
                getRuntimeContext().getIndexOfThisSubtask(), context.isRestored(), plan.getChangeSeq(),
                plan.getCeiling());
    }

    @Override
    public void processElement1(StreamRecord<T> element) throws Exception {
        // demo: the level, episode and incident of the zone of the reading.
        T value = element.getValue();
        ZoneLevel zone = value.getZoneId() == null ? null : plan.getZones().get(value.getZoneId());
        if (zone != null) {
            value.setLevel(WaterLevel.valueOf(zone.getLevel()));
            value.setEpisodeKey(zone.getEpisodeKey());
            value.setEpisodeSeq(zone.getEpisodeSeq());
            value.setIncidentId(zone.getIncidentId());
        } else {
            value.setLevel(defaultLevel);
            value.setEpisodeKey(null);
            value.setEpisodeSeq(0);
            value.setIncidentId(null);
        }
        value.setChangeSeq(plan.getChangeSeq());
        output.collect(element);
    }

    @Override
    public void processElement2(StreamRecord<ZoneLevelPlan> element) throws Exception {
        // demo: every plan replaces the stored one; the book already counted the change.
        ZoneLevelPlan next = element.getValue();
        if (next == null) {
            return;
        }
        if (next.getChangeSeq() != plan.getChangeSeq()) {
            LOG.info("ZoneLevelStampOperator {}: changeSeq {} -> {}, ceiling {}",
                    getRuntimeContext().getIndexOfThisSubtask(), plan.getChangeSeq(), next.getChangeSeq(),
                    next.getCeiling());
        }
        state.put(KEY_PLAN, JSON.writeValueAsString(next));
        use(next);
        // Drain signal on a change; idempotent re-send on a heartbeat.
        output.emitWatermark(new Watermark(plan.getChangeSeq()));
    }

    // demo: the plan in force and its default level, parsed once per plan.
    private void use(ZoneLevelPlan next) {
        plan = next;
        defaultLevel = next.getDefaultLevel() != null ? WaterLevel.valueOf(next.getDefaultLevel()) : WaterLevel.CONTEXT;
    }

    /** Change number of the plan in force (tests). */
    long currentChangeSeq() {
        return plan.getChangeSeq();
    }

    @Override
    public void processWatermark(Watermark mark) {
        // swallowed: the drain signal is this operator's own watermark
    }

    @Override
    public void processWatermark1(Watermark mark) {
        // swallowed
    }

    @Override
    public void processWatermark2(Watermark mark) {
        // swallowed
    }

    @Override
    public void processWatermarkStatus(WatermarkStatus watermarkStatus) {
        // swallowed
    }

    /**
     * Drops watermark statuses. {@code processWatermarkStatus1/2} are final in {@link AbstractStreamOperator}
     * and forward a combined IDLE status downstream, so the filter sits on the output instead.
     */
    // demo: copied from EpisodeControlOperator.NoWatermarkStatusOutput, which is package-private there.
    static final class NoWatermarkStatusOutput<T> implements Output<StreamRecord<T>> {
        private final Output<StreamRecord<T>> delegate;

        NoWatermarkStatusOutput(Output<StreamRecord<T>> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void emitWatermark(Watermark mark) {
            delegate.emitWatermark(mark);
        }

        @Override
        public void emitWatermarkStatus(WatermarkStatus watermarkStatus) {
            // dropped on purpose
        }

        @Override
        public <X> void collect(OutputTag<X> outputTag, StreamRecord<X> record) {
            delegate.collect(outputTag, record);
        }

        @Override
        public void emitLatencyMarker(LatencyMarker latencyMarker) {
            delegate.emitLatencyMarker(latencyMarker);
        }

        @Override
        public void emitRecordAttributes(RecordAttributes recordAttributes) {
            delegate.emitRecordAttributes(recordAttributes);
        }

        @Override
        public void collect(StreamRecord<T> record) {
            delegate.collect(record);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
