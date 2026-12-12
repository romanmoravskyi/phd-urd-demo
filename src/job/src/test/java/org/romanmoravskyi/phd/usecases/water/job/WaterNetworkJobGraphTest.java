package org.romanmoravskyi.phd.usecases.water.job;

import org.apache.flink.api.common.eventtime.NoWatermarksGenerator;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.streaming.api.transformations.TimestampsAndWatermarksTransformation;
import org.apache.flink.streaming.runtime.partitioner.BroadcastPartitioner;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.usecases.water.level.ZoneWatchEvent;
import org.romanmoravskyi.phd.usecases.water.model.ZoneAlert;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.water.episode.HttpZoneEpisodeStore;
import org.romanmoravskyi.phd.usecases.water.episode.ZoneEpisodeReport;
import org.romanmoravskyi.phd.usecases.water.episode.ZoneEpisodeRouter;
import org.romanmoravskyi.phd.usecases.water.window.ZoneWindowFunction;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The graph of the water job: the zone level stamp, the episode router, the sealing step. */
class WaterNetworkJobGraphTest {

    /** Every vertex uid of contract 9.1. */
    private static final List<String> CONTRACT_UIDS = List.of(
            "zone-watch-kafka-source", "zone-level-combiner", "zone-level-stamp", "zone-level-kafka-sink",
            "zone-window", "zone-episode-router", "zone-episode-sealer", "provenance-sink",
            "readings-archive-sink", "zone-windows-sink", "zone-alert-kafka-sink", "zone-watch-kafka-sink",
            "device-registry-sink", "readings-kafka-source", "water-pack-decoder", "device-registry-decoder",
            "device-registry-join", "reading-prepare", "provenance-control-source");

    private static final List<String> WINDOW_SINKS = List.of(
            "zone-watch-kafka-sink", "zone-alert-kafka-sink", "zone-windows-sink", "provenance-sink");

    private static StreamGraph streamGraph;
    private static JobGraph jobGraph;
    private static List<Transformation<?>> transformations;
    private static Map<String, String> globalParameters;

    @BeforeAll
    static void buildGraph() throws Exception {
        ParameterTool params = ParameterTool.fromPropertiesFile("src/main/resources/demo.properties")
                .mergeWith(ParameterTool.fromMap(Map.of("run.id", "graph-test", "job.type", "water-network")));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(8);
        // The store is only handed to the sealing step here; nothing calls OpenSearch while the graph is built.
        WaterNetworkJob.build(env, params, new HttpZoneEpisodeStore(params), Map.of("017", 3), Map.of("017", 2));
        transformations = new ArrayList<>(env.getTransformations());
        globalParameters = env.getConfig().getGlobalJobParameters().toMap();
        streamGraph = env.getStreamGraph(false);
        jobGraph = streamGraph.getJobGraph();
    }

    private static List<StreamNode> nodes() {
        return new ArrayList<>(streamGraph.getStreamNodes());
    }

    /** The node whose uid is given (for a sink: its writer). */
    private static StreamNode node(String uid) {
        return nodes().stream()
                .filter(n -> uid.equals(n.getTransformationUID()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no node with uid " + uid + " in " + uids()));
    }

    private static Set<String> uids() {
        Set<String> uids = new LinkedHashSet<>();
        for (StreamNode n : nodes()) {
            if (n.getTransformationUID() != null) {
                uids.add(n.getTransformationUID());
            }
        }
        return uids;
    }

    private static List<String> inputUids(StreamNode node) {
        List<String> inputs = new ArrayList<>();
        for (StreamEdge edge : node.getInEdges()) {
            inputs.add(streamGraph.getStreamNode(edge.getSourceId()).getTransformationUID());
        }
        return inputs;
    }

    /** The operator names of every vertex of the job graph, the head first, then the chained ones. */
    private static Map<JobVertex, Set<String>> vertexOperators() {
        ClassLoader loader = WaterNetworkJobGraphTest.class.getClassLoader();
        Map<JobVertex, Set<String>> result = new HashMap<>();
        for (JobVertex vertex : jobGraph.getVertices()) {
            StreamConfig head = new StreamConfig(vertex.getConfiguration());
            Set<String> names = new LinkedHashSet<>();
            names.add(head.getOperatorName());
            for (StreamConfig chained : head.getTransitiveChainedTaskConfigs(loader).values()) {
                names.add(chained.getOperatorName());
            }
            result.put(vertex, names);
        }
        return result;
    }

    private static JobVertex vertexOf(String operatorName) {
        return vertexOperators().entrySet().stream()
                .filter(e -> e.getValue().contains(operatorName))
                .map(Map.Entry::getKey)
                .findFirst()
                .orElseThrow(() -> new AssertionError("no vertex with operator " + operatorName));
    }

    @Test
    void theRunParametersAreTheGlobalJobParameters() {
        assertEquals("backpressure", globalParameters.get("control.source.type"));
        assertEquals("0s:DETAILED", globalParameters.get("control.schedule"));
        assertEquals("graph-test", globalParameters.get("run.id"));
    }

    @Test
    void everyContractUidIsAVertexOperatorNamedAsItsUid() {
        for (String uid : CONTRACT_UIDS) {
            StreamNode node = node(uid);
            String name = node.getOperatorName();
            assertTrue(name.equals(uid) || name.equals("Source: " + uid) || name.startsWith(uid + ": "),
                    uid + " is named " + name);
        }
    }

    @Test
    void theWindowAndItsFourSinksAreOneVertex() {
        JobVertex window = vertexOf("zone-window");
        for (String sink : WINDOW_SINKS) {
            assertEquals(window, vertexOf(node(sink).getOperatorName()), sink + " is not chained to the window");
        }
    }

    @Test
    void noInterimOperatorIsLeft() {
        for (String uid : uids()) {
            assertFalse(uid.startsWith("interim-"), uid);
        }
    }

    @Test
    void theRouterIsInTheWindowVertexBetweenTheWindowAndTheProvenanceSink() {
        assertEquals(vertexOf("zone-window"), vertexOf("zone-episode-router"));
        assertEquals(List.of("zone-window"), inputUids(node("zone-episode-router")));
        assertEquals(List.of("zone-episode-router"), inputUids(node("provenance-sink")));
        assertEquals(StorageDocument.class, node("zone-episode-router").getTypeSerializerOut()
                .createInstance().getClass());
        assertEquals(8, node("zone-episode-router").getParallelism());
    }

    @Test
    void theStampIsANonKeyedOperatorBeforeTheKeyByOfTheWindow() {
        StreamNode stamp = node("zone-level-stamp");
        assertNull(stamp.getStateKeySerializer());
        for (StreamEdge edge : stamp.getInEdges()) {
            String from = streamGraph.getStreamNode(edge.getSourceId()).getTransformationUID();
            if ("zone-level-combiner".equals(from)) {
                assertInstanceOf(BroadcastPartitioner.class, edge.getPartitioner());
            } else {
                assertEquals("reading-prepare", from);
            }
        }
        StreamNode window = node("zone-window");
        assertEquals(1, window.getInEdges().size());
        StreamEdge keyed = window.getInEdges().get(0);
        assertEquals("zone-level-stamp", streamGraph.getStreamNode(keyed.getSourceId()).getTransformationUID());
        assertInstanceOf(KeyGroupStreamPartitioner.class, keyed.getPartitioner());
        assertFalse(vertexOf("zone-level-stamp").equals(vertexOf("zone-window")));
    }

    @Test
    void theSealingStepTakesTheRouterReportsAndTheBookEventsAtParallelismOne() {
        StreamNode sealer = node("zone-episode-sealer");
        assertEquals(1, sealer.getParallelism());
        assertEquals(1, vertexOf("zone-episode-sealer").getMaxParallelism());
        assertEquals(List.of("zone-episode-router", "zone-level-combiner"), inputUids(sealer));
        assertEquals(ZoneEpisodeReport.class, ZoneEpisodeRouter.REPORTS.getTypeInfo().getTypeClass());
        assertTrue(sealer.getOutEdges().isEmpty());
        assertFalse(vertexOf("zone-episode-sealer").equals(vertexOf("zone-window")));
    }

    @Test
    void theWatchAndAlertSinksTakeTheTypedSideOutputsOfTheWindow() {
        assertEquals(ZoneWatchEvent.class, ZoneWindowFunction.WATCH.getTypeInfo().getTypeClass());
        assertEquals(ZoneAlert.class, ZoneWindowFunction.ALERTS.getTypeInfo().getTypeClass());
        assertEquals(List.of("zone-window"), inputUids(node("zone-watch-kafka-sink")));
        assertEquals(List.of("zone-window"), inputUids(node("zone-alert-kafka-sink")));
    }

    @Test
    void noOperatorAssignsTimestampsAndEverySourceHasNoWatermarks() {
        Set<Transformation<?>> all = new HashSet<>();
        List<Transformation<?>> open = new ArrayList<>(transformations);
        while (!open.isEmpty()) {
            Transformation<?> t = open.remove(open.size() - 1);
            if (all.add(t)) {
                open.addAll(t.getInputs());
            }
        }
        int sources = 0;
        for (Transformation<?> t : all) {
            assertFalse(t instanceof TimestampsAndWatermarksTransformation, t.getName() + " assigns timestamps");
            if (t instanceof SourceTransformation<?, ?, ?> source) {
                sources++;
                assertInstanceOf(NoWatermarksGenerator.class,
                        source.getWatermarkStrategy().createWatermarkGenerator(null), t.getName());
            }
        }
        assertEquals(4, sources);
    }

    @Test
    void theArchiveTakesThePreparedReadingsBeforeTheStamp() {
        assertEquals(List.of("reading-prepare"), inputUids(node("readings-archive-sink")));
        assertEquals(List.of("reading-prepare", "zone-level-combiner"), inputUids(node("zone-level-stamp")));
        assertEquals(List.of("provenance-control-source", "zone-watch-kafka-source"),
                inputUids(node("zone-level-combiner")));
        assertEquals(List.of("zone-level-stamp"), inputUids(node("zone-window")));
        assertEquals(List.of("device-registry-decoder"), inputUids(node("device-registry-sink")));
    }

    @Test
    void onlyTheControlSourceTheCombinerTheJournalAndTheSealingStepHaveParallelismOne() {
        for (String uid : List.of("provenance-control-source", "zone-level-combiner", "zone-level-kafka-sink",
                "zone-episode-sealer")) {
            assertEquals(1, node(uid).getParallelism(), uid);
        }
        assertEquals(1, vertexOf("zone-level-combiner").getMaxParallelism());
        for (String uid : List.of("zone-window", "zone-level-stamp", "zone-episode-router", "provenance-sink",
                "readings-archive-sink", "reading-prepare")) {
            assertEquals(8, node(uid).getParallelism(), uid);
        }
    }
}
