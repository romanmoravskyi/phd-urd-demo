package org.romanmoravskyi.phd.usecases.adaptiveprovenance.source;

import com.sun.management.OperatingSystemMXBean;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.util.Preconditions;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;

public class ProvenanceControlSourceReader implements SourceReader<ProvenanceControlMessage, ProvenanceControlSourceSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(ProvenanceControlSourceReader.class);

    public static final String K_POLL_MS = "control.poll.ms";
    public static final String K_ESCALATE_POLLS = "control.escalate.polls";
    public static final String K_COOLDOWN_POLLS = "control.cooldown.polls";
    public static final String K_CPU_TO_SUMMARY = "control.cpu.toSummary";
    public static final String K_HEAP_TO_SUMMARY = "control.heap.toSummary";
    public static final String K_CPU_TO_NONE = "control.cpu.toNone";
    public static final String K_HEAP_TO_NONE = "control.heap.toNone";

    private long pollMs;
    private int escalatePolls;
    private int cooldownPolls;
    private double cpuSummaryTh;
    private double cpuNoneTh;
    private double memSummaryTh;
    private double memNoneTh;

    // state
    private volatile boolean running = true;
    // volatile: the metric reporter thread reads this through the provenanceLevelScore gauge.
    private volatile ProvenanceLevel level = ProvenanceLevel.DETAILED;
    private int hotSummaryCnt = 0, hotNoneCnt = 0, coolCnt = 0;

    // metrics
    private final OperatingSystemMXBean os =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private final MemoryMXBean mem = ManagementFactory.getMemoryMXBean();

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "provenance-control-scheduler");
                t.setDaemon(true);
                return t;
            });

    private volatile CompletableFuture<Void> availability = new CompletableFuture<>();

    public ProvenanceControlSourceReader(ParameterTool p, SourceReaderContext context) {
        if (p != null) {
            pollMs = p.getLong(K_POLL_MS);
            escalatePolls = (int) p.getLong(K_ESCALATE_POLLS);
            cooldownPolls = (int) p.getLong(K_COOLDOWN_POLLS);
            cpuSummaryTh = p.getDouble(K_CPU_TO_SUMMARY);
            cpuNoneTh = p.getDouble(K_CPU_TO_NONE);
            memSummaryTh = p.getDouble(K_HEAP_TO_SUMMARY);
            memNoneTh = p.getDouble(K_HEAP_TO_NONE);
        }

        Preconditions.checkArgument(pollMs > 0, "control.poll.ms must be > 0");
        Preconditions.checkArgument(escalatePolls >= 1, "min polls must be >= 1");
        Preconditions.checkArgument(cooldownPolls >= 1, "cooldown polls must be >= 1");
        Preconditions.checkArgument(0.0 <= cpuSummaryTh && cpuSummaryTh <= 1.0, "cpu.toSummary ∈ [0,1]");
        Preconditions.checkArgument(0.0 <= cpuNoneTh && cpuNoneTh <= 1.0, "cpu.toNone ∈ [0,1]");
        Preconditions.checkArgument(cpuSummaryTh < cpuNoneTh, "cpu.toSummary must be < cpu.toNone");

        Preconditions.checkArgument(0.0 <= memSummaryTh && memSummaryTh <= 1.0, "heap.toSummary ∈ [0,1]");
        Preconditions.checkArgument(0.0 <= memNoneTh && memNoneTh <= 1.0, "heap.toNone ∈ [0,1]");
        Preconditions.checkArgument(memSummaryTh < memNoneTh, "heap.toSummary must be < heap.toNone");

        // Export the active level as a Flink metric so Grafana/Prometheus can trace it over time.
        // Score: DETAILED=2, SUMMARY=1, NONE=0 (higher line == more provenance retained).
        // Observability only - nothing in the control loop reads this back.
        if (context != null) {
            final Gauge<Integer> levelGauge = () -> levelScore(level);
            context.metricGroup().gauge("provenanceLevelScore", levelGauge);
        }

        LOG.info("URD simple policy: poll={}ms, minHot={}, cooldown={}, cpuSummaryTh={}, cpuNoneTh={}, memSummaryTh={}, memNoneTh={}",
                pollMs, escalatePolls, cooldownPolls, fmt(cpuSummaryTh), fmt(cpuNoneTh), fmt(memSummaryTh), fmt(memNoneTh));
    }

    private static int levelScore(ProvenanceLevel l) {
        return switch (l) {
            case DETAILED -> 2;
            case SUMMARY -> 1;
            case NONE -> 0;
        };
    }

    @Override public void start() {
        scheduleNext();
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return availability;
    }

    @Override public void close() {
        running = false;
        scheduler.shutdownNow();

        if (!availability.isDone()) {
            availability.complete(null);
        }
    }

    @Override
    public InputStatus pollNext(ReaderOutput<ProvenanceControlMessage> out) {
        if (!running) {
            return InputStatus.END_OF_INPUT;
        }

        double cpu = clamp01(os.getProcessCpuLoad());
        double heap = heapRatio();

        // classify current sample
        boolean isHotNone = (cpu >= cpuNoneTh) || (heap >= memNoneTh);
        boolean isHotSummary = (cpu >= cpuSummaryTh && cpu < cpuNoneTh) || (heap >= memSummaryTh && heap < memNoneTh);
        boolean isCool = (cpu < cpuSummaryTh) || (heap < memSummaryTh);

        // update counters
        if (isHotNone)        { hotNoneCnt++; hotSummaryCnt = 0; coolCnt = 0; }
        else if (isHotSummary){ hotSummaryCnt++; hotNoneCnt = 0; coolCnt = 0; }
        else /* cool */       { coolCnt++; hotNoneCnt = 0; hotSummaryCnt = 0; }

        ProvenanceLevel prev = level;

        // escalate quickly
        if (isHotNone && hotNoneCnt >= escalatePolls) {
            level = ProvenanceLevel.NONE;
        } else if (isHotSummary && hotSummaryCnt >= escalatePolls && level == ProvenanceLevel.DETAILED) {
            level = ProvenanceLevel.SUMMARY;
        } else if (isCool && coolCnt >= cooldownPolls) { // relax slowly (requires cool for a while)
            if (level == ProvenanceLevel.NONE) {
                level = ProvenanceLevel.SUMMARY;
            } else {
                if (level == ProvenanceLevel.SUMMARY) level = ProvenanceLevel.DETAILED;
            }
        }

        if (level != prev) {
            LOG.info("URD control switch -> {} (cpu={}, heap={})", level, fmt(cpu), fmt(heap));
            // reset after a switch to avoid immediate bounce
            hotNoneCnt = hotSummaryCnt = coolCnt = 0;
        } else {
            LOG.debug("URD control poll (stay {}) cpu={} heap={}", level, fmt(cpu), fmt(heap));
        }

        out.collect(new ProvenanceControlMessage(level));

        scheduleNext();
        return InputStatus.NOTHING_AVAILABLE;
    }

    private void scheduleNext() {
        if (!running || scheduler.isShutdown()) {
            return;
        }

        CompletableFuture<Void> next = new CompletableFuture<>();
        availability = next;

        try {
            scheduler.schedule(() -> next.complete(null), pollMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignore) {
            // shutdown raced; ensure reader unblocks and exits
            next.complete(null);
        }
    }

    private double heapRatio() {
        MemoryUsage u = mem.getHeapMemoryUsage();
        long used = u.getUsed();
        long max = u.getMax() > 0 ? u.getMax() : u.getCommitted();
        if (max <= 0) return 0.0;
        return clamp01((double) used / (double) max);
    }

    private static double clamp01(double v) {
        return (Double.isNaN(v) || v < 0.0) ? 0.0 : Math.max(0.0, Math.min(1.0, v));
    }

    private static String fmt(double v) {
        return String.format("%.3f", v);
    }

    @Override public List<ProvenanceControlSourceSplit> snapshotState(long checkpointId) { return Collections.emptyList(); }
    @Override public void addSplits(List<ProvenanceControlSourceSplit> splits) {}
    @Override public void notifyNoMoreSplits() {}
}
