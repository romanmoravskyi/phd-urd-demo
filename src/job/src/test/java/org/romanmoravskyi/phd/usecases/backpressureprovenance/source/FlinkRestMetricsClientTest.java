package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

import org.testng.annotations.Test;

import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * Unit tests for {@link FlinkRestMetricsClient}'s JSON parsing, run against captured Flink 1.19 REST samples.
 * No HTTP and no Flink runtime are involved: only the static parsing helpers are exercised.
 */
public class FlinkRestMetricsClientTest {

    private static final double EPS = 1e-9;

    // GET /jobs/overview  (fields: jid, name, state)
    private static final String JOBS_JSON = """
            {"jobs":[
              {"jid":"0011223344556677889900aabbccddee","name":"URD-adaptive-provenance-x","state":"FINISHED"},
              {"jid":"aabbccddeeff00112233445566778899","name":"URD-backpressure-provenance-x","state":"RUNNING"}
            ]}""";

    private static final String JOBS_NONE_RUNNING_JSON = """
            {"jobs":[{"jid":"0011223344556677889900aabbccddee","name":"URD-backpressure-provenance-x","state":"INITIALIZING"}]}""";

    // Two RUNNING jobs sharing the window operator name: the side-by-side sink-slowdown scenario.
    private static final String JOBS_TWO_RUNNING_JSON = """
            {"jobs":[
              {"jid":"1111111111111111111111111111aaaa","name":"URD-adaptive-provenance-x","state":"RUNNING"},
              {"jid":"2222222222222222222222222222bbbb","name":"URD-backpressure-provenance-x","state":"RUNNING"}
            ]}""";

    // GET /jobs/{jid}
    private static final String JOB_DETAIL_JSON = """
            {"jid":"aabbccddeeff00112233445566778899","name":"URD-backpressure-provenance-x","state":"RUNNING",
             "vertices":[
               {"id":"cbc357ccb763df2852fee8c4fc7d55f2","name":"Source: kafka-source"},
               {"id":"90bea66de1c231edf33913ecd54406c1","name":"sensor-reading-anomaly-process-window-function -> anomaly-detection-result-process-function"},
               {"id":"ea632d67b7d595e5b851708ae9ad79d6","name":"backpressure-control-source"}
             ]}""";

    // GET /jobs/{jid}: the real four-vertex backpressure-job graph, with the `plan` edges Flink 1.19 returns.
    // A = source chain, B = control source (parallelism 1), C = broadcast-process, D = terminal window+sinks.
    private static final String JOB_PLAN_JSON = """
            {"jid":"aabbccddeeff00112233445566778899","name":"URD-backpressure-provenance-x","state":"RUNNING",
             "vertices":[
               {"id":"aaaa000000000000000000000000aaaa","name":"Source: kafka-source -> sensor-reading-map-function"},
               {"id":"bbbb000000000000000000000000bbbb","name":"Source: backpressure-control-source"},
               {"id":"cccc000000000000000000000000cccc","name":"sensor-reading-provenance-process-function"},
               {"id":"dddd000000000000000000000000dddd","name":"sensor-reading-anomaly-process-window-function -> anomaly-detection-result-process-function -> (Sink: os, Sink: kafka)"}
             ],
             "plan":{"jid":"aabbccddeeff00112233445566778899","nodes":[
               {"id":"dddd000000000000000000000000dddd","parallelism":8,
                "inputs":[{"num":0,"id":"cccc000000000000000000000000cccc","ship_strategy":"HASH","exchange":"pipelined_bounded"}]},
               {"id":"cccc000000000000000000000000cccc","parallelism":8,
                "inputs":[{"num":0,"id":"aaaa000000000000000000000000aaaa","ship_strategy":"FORWARD","exchange":"pipelined_bounded"},
                          {"num":1,"id":"bbbb000000000000000000000000bbbb","ship_strategy":"BROADCAST","exchange":"pipelined_bounded"}]},
               {"id":"aaaa000000000000000000000000aaaa","parallelism":8},
               {"id":"bbbb000000000000000000000000bbbb","parallelism":1}
             ]}}""";

    // GET /jobs/{jid}/vertices/{vid}/backpressure
    private static final String BACKPRESSURE_JSON = """
            {"status":"ok","backpressure-level":"high","end-timestamp":1718800000000,
             "subtasks":[
               {"subtask":0,"backpressure-level":"ok","ratio":0.10,"idleRatio":0.70,"busyRatio":0.20},
               {"subtask":1,"backpressure-level":"high","ratio":0.62,"idleRatio":0.08,"busyRatio":0.30}
             ]}""";

    private static final String BACKPRESSURE_EMPTY_JSON = """
            {"status":"deprecated","backpressure-level":"ok","subtasks":[]}""";

    // GET /jobs/{jid}/vertices/{vid}/subtasks/metrics?get=...&agg=max
    private static final String METRICS_JSON = """
            [
              {"id":"busyTimeMsPerSecond","max":420.0},
              {"id":"backPressuredTimeMsPerSecond","max":550.0},
              {"id":"idleTimeMsPerSecond","max":30.0}
            ]""";

    private static final String METRICS_NO_BP_JSON = """
            [{"id":"busyTimeMsPerSecond","max":900.0},{"id":"idleTimeMsPerSecond","max":100.0}]""";

    @Test
    public void picksTheRunningJob() throws Exception {
        assertEquals(FlinkRestMetricsClient.parseRunningJobId(JOBS_JSON, "backpressure-provenance"),
                "aabbccddeeff00112233445566778899");
    }

    @Test
    public void picksSoleRunningJobWhenNeedleEmpty() throws Exception {
        assertEquals(FlinkRestMetricsClient.parseRunningJobId(JOBS_JSON, null),
                "aabbccddeeff00112233445566778899");
    }

    @Test
    public void disambiguatesByNeedleAmongMultipleRunningJobs() throws Exception {
        assertEquals(FlinkRestMetricsClient.parseRunningJobId(JOBS_TWO_RUNNING_JSON, "backpressure-provenance"),
                "2222222222222222222222222222bbbb");
    }

    @Test
    public void returnsNullWhenMultipleRunningAndNoneMatchNeedle() throws Exception {
        assertNull(FlinkRestMetricsClient.parseRunningJobId(JOBS_TWO_RUNNING_JSON, "storage-provenance"));
    }

    @Test
    public void returnsNullWhenNoJobIsRunning() throws Exception {
        assertNull(FlinkRestMetricsClient.parseRunningJobId(JOBS_NONE_RUNNING_JSON, "backpressure-provenance"));
    }

    @Test
    public void resolvesVertexByNameContains() throws Exception {
        var probes = FlinkRestMetricsClient.parseNamedVertex(
                JOB_DETAIL_JSON, "sensor-reading-anomaly-process-window-function");
        assertEquals(probes.size(), 1);
        assertEquals(probes.get(0).id(), "90bea66de1c231edf33913ecd54406c1");
    }

    @Test
    public void returnsNullWhenNoVertexMatches() throws Exception {
        assertTrue(FlinkRestMetricsClient.parseNamedVertex(JOB_DETAIL_JSON, "no-such-operator").isEmpty());
    }

    @Test
    public void backpressureTakesWorstSubtaskRatio() throws Exception {
        OperatorSaturation s = FlinkRestMetricsClient.parseBackpressure(BACKPRESSURE_JSON);
        assertEquals(s.saturation(), 0.62, EPS); // max(0.10, 0.62)
        assertEquals(s.busyRatio(), 0.30, EPS);  // max(0.20, 0.30)
        assertEquals(s.idleRatio(), 0.70, EPS);  // max(0.70, 0.08)
    }

    @Test
    public void backpressureReturnsNullForNoSubtasks() throws Exception {
        assertNull(FlinkRestMetricsClient.parseBackpressure(BACKPRESSURE_EMPTY_JSON));
    }

    @Test
    public void metricsDerivesSaturationFromBackpressureTime() throws Exception {
        OperatorSaturation s = FlinkRestMetricsClient.parseMetrics(METRICS_JSON);
        assertEquals(s.saturation(), 0.55, EPS); // 550 / 1000
        assertEquals(s.busyRatio(), 0.42, EPS);  // 420 / 1000
        assertEquals(s.idleRatio(), 0.03, EPS);  // 30 / 1000
    }

    @Test
    public void metricsReturnsNullWithoutBackpressureTime() throws Exception {
        assertNull(FlinkRestMetricsClient.parseMetrics(METRICS_NO_BP_JSON));
    }

    // --- probe set resolution (the generalised, non-terminal probe) -------------------------------------------

    @Test
    public void nonTerminalProbeSetExcludesTheTerminalVertex() throws Exception {
        var probes = FlinkRestMetricsClient.parseNonTerminalVertices(JOB_PLAN_JSON, List.of());
        var names = probes.stream().map(FlinkRestMetricsClient.VertexRef::name).toList();
        assertEquals(names.size(), 3);
        assertTrue(names.stream().anyMatch(n -> n.contains("kafka-source")));
        assertTrue(names.stream().anyMatch(n -> n.contains("backpressure-control-source")));
        assertTrue(names.stream().anyMatch(n -> n.contains("sensor-reading-provenance-process-function")));
        // the window+sinks vertex has no downstream consumer -> no output buffers -> backpressure is 0 by construction
        assertTrue(names.stream().noneMatch(n -> n.contains("window-function")));
    }

    @Test
    public void nonTerminalProbeSetHonoursExcludeNeedles() throws Exception {
        var probes = FlinkRestMetricsClient.parseNonTerminalVertices(JOB_PLAN_JSON, List.of("control-source"));
        var names = probes.stream().map(FlinkRestMetricsClient.VertexRef::name).toList();
        assertEquals(names.size(), 2); // source chain + broadcast-process; the parallelism-1 control source is out
        assertTrue(names.stream().noneMatch(n -> n.contains("control-source")));
    }

    @Test
    public void nonTerminalProbeSetIsEmptyWithoutPlanEdges() throws Exception {
        // JOB_DETAIL_JSON carries no `plan` -> terminal cannot be told from non-terminal; caller re-resolves
        assertTrue(FlinkRestMetricsClient.parseNonTerminalVertices(JOB_DETAIL_JSON, List.of()).isEmpty());
    }

    @Test
    public void singleScopeResolvesTheNamedVertexOnly() throws Exception {
        var probes = FlinkRestMetricsClient.parseNamedVertex(JOB_PLAN_JSON, "sensor-reading-provenance-process-function");
        assertEquals(probes.size(), 1);
        assertEquals(probes.get(0).id(), "cccc000000000000000000000000cccc");
    }

    @Test
    public void singleScopeIsEmptyWhenNoVertexMatches() throws Exception {
        assertTrue(FlinkRestMetricsClient.parseNamedVertex(JOB_PLAN_JSON, "no-such-operator").isEmpty());
    }

    @Test
    public void probeScopeParsesBothModesAndDefaultsToNonTerminal() {
        assertEquals(ProbeScope.parse(null), ProbeScope.NON_TERMINAL);
        assertEquals(ProbeScope.parse("non-terminal"), ProbeScope.NON_TERMINAL);
        assertEquals(ProbeScope.parse(" SINGLE "), ProbeScope.SINGLE);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void probeScopeRejectsUnknownValues() {
        ProbeScope.parse("window-only");
    }

    @Test
    public void needlesAreSplitAndTrimmed() {
        assertEquals(FlinkRestMetricsClient.parseNeedles("control-source, kafka-source "),
                List.of("control-source", "kafka-source"));
        assertTrue(FlinkRestMetricsClient.parseNeedles("  ").isEmpty());
        assertTrue(FlinkRestMetricsClient.parseNeedles(null).isEmpty());
    }

    @Test
    public void saturationIsClampedIntoUnitRange() throws Exception {
        OperatorSaturation s = FlinkRestMetricsClient.parseMetrics(
                "[{\"id\":\"backPressuredTimeMsPerSecond\",\"max\":1200.0}]");
        assertTrue(s.saturation() <= 1.0 && s.saturation() >= 0.0);
        assertEquals(s.saturation(), 1.0, EPS);
    }
}
