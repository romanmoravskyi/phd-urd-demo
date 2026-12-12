package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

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

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;

/**
 * Backpressure-driven provenance controller.
 *
 * <p>Architecturally identical to {@code ProvenanceControlSourceReader}: same FLIP-27 lifecycle, same
 * single-thread {@link ScheduledExecutorService}, same {@link CompletableFuture} availability, and the
 * <b>same hot/cool counter policy</b> (intentional continuity with the CPU-driven controller). The only change is the control
 * signal: instead of sampling JVM CPU/heap via JMX, it reads the saturation (backpressure ratio) from the Flink
 * REST API. The intended <i>self-regulating</i> case is expensive lineage &rarr; the pipeline slows &rarr;
 * backpressure rises &rarr; demote; backpressure falls &rarr; promote. (Note: whether demotion actually
 * <i>relieves</i> a given stall depends on that stall's cause: an external slow sink that also delays the
 * level-invariant primary output is <b>detected</b> by this signal but not relieved by demotion.
 * The controller's job is to detect saturation and act; closed-loop relief is a
 * property of the workload, not of the controller.)
 *
 * <p><b>Where the signal is read ({@link ProbeScope}).</b> Flink measures backpressure on a task's <i>output</i>
 * network buffers, so a bottleneck surfaces <b>upstream</b> of itself, never at it. By default the reader
 * therefore takes {@code max(saturation)} over <b>every non-terminal vertex</b> (the source chain and the
 * broadcast-process vertex), which is blind to no bottleneck in the graph: whichever vertex saturates, its
 * upstream neighbour is in the probe set. Probing one fixed vertex ({@code control.probe.scope=single}, kept for
 * back-compat) has a blind spot at the probed vertex itself: if DETAILED stamping ever saturated the
 * broadcast-process vertex, that vertex would read busy&asymp;1000 / backpressured&asymp;0 and the signal would
 * appear only on the Kafka source task upstream of it. The terminal window+sinks vertex is excluded because it
 * has no output buffers and reads exactly {@code 0.000} at every sample (verified on the cluster).
 *
 * <p>{@code busyRatio} / {@code idleRatio} are carried for diagnostics and <b>never enter the decision</b>: busy
 * time is a residual ({@code 1000 − idle − backPressured}), so under a downstream stall the probed vertex reads
 * <i>cool</i> on busy time exactly when it must read <i>hot</i>.
 *
 * <p>The asymmetry matches the CPU-driven controller: escalation is <b>fast</b> ({@code escalatePolls} consecutive hot polls
 * demote: polls in {@code [toSummary, toNone)} take {@code DETAILED} to {@code SUMMARY}, while polls at or above
 * {@code toNone} set {@code NONE} from any level, so {@code DETAILED} can skip {@code SUMMARY}); recovery is <b>slow</b> ({@code cooldownPolls} consecutive cool polls
 * promote one level toward {@code DETAILED}, never {@code NONE}&rarr;{@code DETAILED} directly). Counters reset
 * on every switch.
 *
 * <p>Robustness: the REST fetch runs on the scheduler thread (never on the source mailbox), carries a short
 * timeout, and on timeout/error the previous reading is reused. Before the job id resolves (job not yet
 * running), the controller stays on the safe default {@link ProvenanceLevel#DETAILED} and keeps polling;
 * level transitions begin only after the first successful read.
 */
public class BackpressureControlSourceReader implements SourceReader<ProvenanceControlMessage, BackpressureControlSourceSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(BackpressureControlSourceReader.class);

    // Reused generic controller keys (shared with the CPU-driven reader, by name).
    public static final String K_POLL_MS = "control.poll.ms";
    public static final String K_ESCALATE_POLLS = "control.escalate.polls";
    public static final String K_COOLDOWN_POLLS = "control.cooldown.polls";
    // Backpressure-specific keys.
    public static final String K_BP_TO_SUMMARY = "control.backpressure.toSummary";
    public static final String K_BP_TO_NONE = "control.backpressure.toNone";
    public static final String K_TARGET_OPERATOR = "control.target.operator.name";
    public static final String K_PROBE_SCOPE = "control.probe.scope";
    public static final String K_PROBE_EXCLUDE = "control.probe.exclude.operators";
    // Ablation only (sink-throttle experiment). Default backpressure; never ship 'busy'.
    public static final String K_SIGNAL = "control.signal";
    public static final String K_REST_ADDRESS = "flink.rest.address";
    public static final String K_REST_PORT = "flink.rest.port";
    public static final String K_REST_TIMEOUT_MS = "control.rest.timeout.ms";
    // job.type doubles as the job-name needle: the deployed job name is "URD-{job.type}-{runId}".
    public static final String K_JOB_TYPE = "job.type";

    // Only consulted under ProbeScope.SINGLE. The vertex UPSTREAM of the bottleneck: Flink surfaces
    // backpressure on a task's output buffers, so the window operator's saturation shows up on the
    // process-function vertex feeding the keyBy shuffle, not on the terminal window+sinks task (whose
    // backpressure reads ~0).
    private static final String DEFAULT_TARGET_OPERATOR = "sensor-reading-provenance-process-function";
    // A parallelism-1 control source emits one tiny record per poll and is idle in between, so its
    // backpressure ratio is a jumpy, low-duty-cycle estimator: and probing it would fold the controller's
    // own emission path into its input signal. Keep it out of the max().
    private static final String DEFAULT_PROBE_EXCLUDE = "control-source";
    private static final String DEFAULT_REST_ADDRESS = "localhost";
    private static final int DEFAULT_REST_PORT = 8081;
    private static final long DEFAULT_REST_TIMEOUT_MS = 2000L;

    private long pollMs;
    private int escalatePolls;
    private int cooldownPolls;
    private double summaryTh;
    private double noneTh;
    private ControlSignal signal = ControlSignal.BACKPRESSURE;

    // state ('level' is volatile because the metric reporter thread reads it via the gauge below)
    private volatile boolean running = true;
    private volatile ProvenanceLevel level = ProvenanceLevel.DETAILED;
    private int hotSummaryCnt = 0, hotNoneCnt = 0, coolCnt = 0;

    // metric source
    private final FlinkRestMetricsClient client;
    private volatile OperatorSaturation latest = null; // last good reading (reused on poll failure)
    private volatile boolean haveReading = false;       // false until the first successful read
    // Monotonic id bumped by the scheduler on every SUCCESSFUL new read. pollNext compares it against
    // lastAppliedVersion so a held (re-used) reading is not counted as fresh evidence: without this, a
    // string of REST failures would keep re-classifying the same stale sample and could demote/promote on
    // zero new data (e.g. a frozen 0.55 reading demoting to NONE after two timeouts).
    private volatile long readingVersion = 0L;
    private long lastAppliedVersion = 0L; // mailbox-thread-only

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "backpressure-control-scheduler");
                t.setDaemon(true);
                return t;
            });

    private volatile CompletableFuture<Void> availability = new CompletableFuture<>();

    public BackpressureControlSourceReader(ParameterTool p, SourceReaderContext context) {
        String address = DEFAULT_REST_ADDRESS;
        int port = DEFAULT_REST_PORT;
        String targetOperator = DEFAULT_TARGET_OPERATOR;
        String jobNameNeedle = null;
        long timeoutMs = DEFAULT_REST_TIMEOUT_MS;
        ProbeScope probeScope = ProbeScope.NON_TERMINAL;
        List<String> probeExclude = FlinkRestMetricsClient.parseNeedles(DEFAULT_PROBE_EXCLUDE);

        if (p != null) {
            pollMs = p.getLong(K_POLL_MS);
            escalatePolls = (int) p.getLong(K_ESCALATE_POLLS);
            cooldownPolls = (int) p.getLong(K_COOLDOWN_POLLS);
            summaryTh = p.getDouble(K_BP_TO_SUMMARY);
            noneTh = p.getDouble(K_BP_TO_NONE);
            address = p.get(K_REST_ADDRESS, address);
            port = p.getInt(K_REST_PORT, port);
            targetOperator = p.get(K_TARGET_OPERATOR, targetOperator);
            jobNameNeedle = p.get(K_JOB_TYPE, null);
            timeoutMs = p.getLong(K_REST_TIMEOUT_MS, timeoutMs);
            probeScope = ProbeScope.parse(p.get(K_PROBE_SCOPE, null));
            probeExclude = FlinkRestMetricsClient.parseNeedles(p.get(K_PROBE_EXCLUDE, DEFAULT_PROBE_EXCLUDE));
            signal = ControlSignal.parse(p.get(K_SIGNAL, null));
        }

        Preconditions.checkArgument(pollMs > 0, "control.poll.ms must be > 0");
        Preconditions.checkArgument(escalatePolls >= 1, "escalate polls must be >= 1");
        Preconditions.checkArgument(cooldownPolls >= 1, "cooldown polls must be >= 1");
        Preconditions.checkArgument(0.0 <= summaryTh && summaryTh <= 1.0, "backpressure.toSummary ∈ [0,1]");
        Preconditions.checkArgument(0.0 <= noneTh && noneTh <= 1.0, "backpressure.toNone ∈ [0,1]");
        Preconditions.checkArgument(summaryTh < noneTh, "backpressure.toSummary must be < backpressure.toNone");
        Preconditions.checkArgument(timeoutMs > 0, "control.rest.timeout.ms must be > 0");

        // BUSY only makes sense at a FIXED vertex. Under NON_TERMINAL the probe picks the winner by max
        // SATURATION and would then threshold that vertex's busyRatio: neither the max-busy vertex nor the
        // fixed observation point the ablation claims to model, i.e. a meaningless arm. Force SINGLE so a
        // misconfiguration cannot silently produce a bogus result.
        if (signal == ControlSignal.BUSY && probeScope == ProbeScope.NON_TERMINAL) {
            LOG.warn("control.signal=BUSY requires control.probe.scope=single (busy is only defined at a fixed "
                    + "vertex); overriding scope NON_TERMINAL -> SINGLE on '{}'.", targetOperator);
            probeScope = ProbeScope.SINGLE;
        }

        this.client = new FlinkRestMetricsClient(
                address, port, targetOperator, jobNameNeedle, probeScope, probeExclude, Duration.ofMillis(timeoutMs));

        // Export the active level as a Flink metric so Grafana/Prometheus can trace it over time.
        // Score: DETAILED=2, SUMMARY=1, NONE=0 (higher line == more provenance retained).
        if (context != null) {
            final Gauge<Integer> levelGauge = () -> levelScore(level);
            context.metricGroup().gauge("provenanceLevelScore", levelGauge);
        }

        if (signal == ControlSignal.BUSY) {
            LOG.warn("control.signal=BUSY - this is the FALSIFYING ABLATION arm (expected to fail under a "
                    + "slow sink), not the backpressure controller. Set control.signal=backpressure to ship."); // demo: message reworded
        }
        LOG.info("Control policy: signal={}, poll={}ms, escalate={}, cooldown={}, toSummary={}, toNone={}, scope={}, target='{}', exclude={}, rest={}:{}, timeout={}ms",
                signal, pollMs, escalatePolls, cooldownPolls, fmt(summaryTh), fmt(noneTh),
                probeScope, probeScope == ProbeScope.SINGLE ? targetOperator : "(all non-terminal vertices)",
                probeExclude, address, port, timeoutMs);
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

        OperatorSaturation reading = latest;
        if (!haveReading || reading == null) {
            // startup safety: REST/job not ready yet -> emit the safe default and keep polling
            out.collect(new ProvenanceControlMessage(level)); // level == DETAILED until the first read
            LOG.debug("Backpressure control: no reading yet, staying {}", level);
            scheduleNext();
            return InputStatus.NOTHING_AVAILABLE;
        }

        long version = readingVersion;
        if (version == lastAppliedVersion) {
            // this poll's reading is HELD (the last scheduled fetch failed or has not produced a new
            // sample yet). Re-classifying it would count the same evidence twice, so hold the level and
            // do not touch the counters.
            out.collect(new ProvenanceControlMessage(level));
            LOG.debug("Backpressure control: no new reading, staying {}", level);
            scheduleNext();
            return InputStatus.NOTHING_AVAILABLE;
        }
        lastAppliedVersion = version;

        // The control signal. BACKPRESSURE is the shipped signal; BUSY is the falsifying ablation arm and is
        // expected to fail under a slow sink (busy time is a residual, so a backpressured vertex reads
        // COOL). Everything downstream of this line - policy, counters, thresholds, poll cadence - is
        // identical for BACKPRESSURE vs BUSY on THIS reader, so that pairing is a clean signal ablation.
        // (The comparison against the CPU-driven controller is a whole-controller comparison, not a signal
        // ablation: that controller has its own poll cadence and thresholds.)
        double signalValue = signal == ControlSignal.BUSY ? reading.busyRatio() : reading.saturation();

        if (Double.isNaN(signalValue)) {
            // the chosen signal was not exposed this cycle -> hold the level rather than treat it as cool
            LOG.warn("Control signal {} unavailable this poll, staying {}", signal, level);
            out.collect(new ProvenanceControlMessage(level));
            scheduleNext();
            return InputStatus.NOTHING_AVAILABLE;
        }

        // classify current sample (thresholded on the dataflow signal instead of CPU/heap)
        boolean isHotNone = signalValue >= noneTh;
        boolean isHotSummary = signalValue >= summaryTh && signalValue < noneTh;
        boolean isCool = signalValue < summaryTh;

        // update counters
        if (isHotNone)        { hotNoneCnt++; hotSummaryCnt = 0; coolCnt = 0; }
        else if (isHotSummary){ hotSummaryCnt++; hotNoneCnt = 0; coolCnt = 0; }
        else /* cool */       { coolCnt++; hotNoneCnt = 0; hotSummaryCnt = 0; }

        ProvenanceLevel prev = level;

        // escalate quickly (lower the detail level under saturation)
        if (isHotNone && hotNoneCnt >= escalatePolls) {
            level = ProvenanceLevel.NONE;
        } else if (isHotSummary && hotSummaryCnt >= escalatePolls && level == ProvenanceLevel.DETAILED) {
            level = ProvenanceLevel.SUMMARY;
        } else if (isCool && coolCnt >= cooldownPolls) { // relax slowly (requires cool for a while)
            if (level == ProvenanceLevel.NONE) {
                level = ProvenanceLevel.SUMMARY;
            } else if (level == ProvenanceLevel.SUMMARY) {
                level = ProvenanceLevel.DETAILED;
            }
        }

        if (level != prev) {
            LOG.info("Control switch -> {} (signal={} value={} at '{}'; saturation={}, busy={}, idle={})",
                    level, signal, fmt(signalValue), reading.vertexName(),
                    fmt(reading.saturation()), fmt(reading.busyRatio()), fmt(reading.idleRatio()));
            // reset after a switch to avoid immediate bounce
            hotNoneCnt = hotSummaryCnt = coolCnt = 0;
        } else {
            LOG.debug("Control poll (stay {}) signal={} value={} at '{}' saturation={} busy={} idle={}",
                    level, signal, fmt(signalValue), reading.vertexName(),
                    fmt(reading.saturation()), fmt(reading.busyRatio()), fmt(reading.idleRatio()));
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
            scheduler.schedule(() -> {
                // fetch off the mailbox thread; reuse the last reading on any failure
                try {
                    OperatorSaturation reading = client.poll();
                    if (reading != null) {
                        latest = reading;
                        haveReading = true;
                        readingVersion++; // signal pollNext that this is a genuinely new sample
                    }
                } catch (Throwable t) {
                    LOG.warn("Backpressure metric poll failed, reusing last reading: {}", t.toString());
                } finally {
                    next.complete(null);
                }
            }, pollMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignore) {
            // shutdown raced; ensure reader unblocks and exits
            next.complete(null);
        }
    }

    private static String fmt(double v) {
        return Double.isNaN(v) ? "n/a" : String.format("%.3f", v);
    }

    @Override public List<BackpressureControlSourceSplit> snapshotState(long checkpointId) { return Collections.emptyList(); }
    @Override public void addSplits(List<BackpressureControlSourceSplit> splits) {}
    @Override public void notifyNoMoreSplits() {}
}
