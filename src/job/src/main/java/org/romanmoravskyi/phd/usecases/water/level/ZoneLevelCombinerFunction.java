package org.romanmoravskyi.phd.usecases.water.level;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The combining node of the zone levels, parallelism 1: input 1 is the ceiling of the control source (its heartbeat
 * included), input 2 is the watch topic. Every input goes through the {@link ZoneLevelBook}; the main output is the
 * plan for the stamp, the journal records and the book events leave on the side outputs in the order of the changes,
 * ahead of the plan. The book is kept in a {@code ListState} of {@link ZoneLevelBookState}.
 */
public class ZoneLevelCombinerFunction
        extends CoProcessFunction<ProvenanceControlMessage, ZoneWatchEvent, ZoneLevelPlan>
        implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;

    /** Journal records of the topic output.zone-level. */
    public static final OutputTag<ZoneLevelChange> JOURNAL = new OutputTag<>("zone-level-journal") { };

    /** Book events for the storage side (incidents, episode closing). */
    public static final OutputTag<ZoneBookEvent> BOOK_EVENTS = new OutputTag<>("zone-book-events") { };

    private final ZoneLevelSettings settings;
    private final String runId;
    private final HashMap<String, Integer> lastEpisodeSeqByZone;
    private final HashMap<String, Integer> lastIncidentSeqByZone;

    private transient ListState<ZoneLevelBookState> stateHandle;
    private transient ZoneLevelBook book;

    public ZoneLevelCombinerFunction(ZoneLevelSettings settings, String runId,
                                     Map<String, Integer> lastEpisodeSeqByZone,
                                     Map<String, Integer> lastIncidentSeqByZone) {
        if (settings == null) {
            throw new IllegalArgumentException("Settings must not be null");
        }
        this.settings = settings;
        this.runId = runId;
        this.lastEpisodeSeqByZone = lastEpisodeSeqByZone == null ? new HashMap<>() : new HashMap<>(lastEpisodeSeqByZone);
        this.lastIncidentSeqByZone = lastIncidentSeqByZone == null ? new HashMap<>() : new HashMap<>(lastIncidentSeqByZone);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        stateHandle = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("zone-level-book-state", ZoneLevelBookState.class));
        book = new ZoneLevelBook(settings, runId, lastEpisodeSeqByZone, lastIncidentSeqByZone);
        ZoneLevelBookState restored = null;
        for (ZoneLevelBookState s : stateHandle.get()) {
            restored = s;
        }
        if (restored != null) {
            book.restore(restored);
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        stateHandle.update(List.of(book.snapshot()));
    }

    @Override
    public void processElement1(ProvenanceControlMessage message, Context ctx, Collector<ZoneLevelPlan> out) {
        long at = ctx.timerService().currentProcessingTime();
        emit(book.onCeiling(message == null ? null : message.getProvenanceMode(), at), ctx, out);
    }

    @Override
    public void processElement2(ZoneWatchEvent event, Context ctx, Collector<ZoneLevelPlan> out) {
        long at = ctx.timerService().currentProcessingTime();
        emit(book.onWatch(event, at), ctx, out);
    }

    private static void emit(ZoneLevelBook.Result result, Context ctx, Collector<ZoneLevelPlan> out) {
        for (ZoneLevelChange change : result.getChanges()) {
            ctx.output(JOURNAL, change);
        }
        for (ZoneBookEvent event : result.getEvents()) {
            ctx.output(BOOK_EVENTS, event);
        }
        out.collect(result.getPlan());
    }
}
