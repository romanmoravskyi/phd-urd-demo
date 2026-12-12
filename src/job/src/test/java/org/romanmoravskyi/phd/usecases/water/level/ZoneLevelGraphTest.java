package org.romanmoravskyi.phd.usecases.water.level;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.runtime.partitioner.BroadcastPartitioner;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The level graph: combining node, journal sink and stamp, built on test sources. */
class ZoneLevelGraphTest {

    private static ParameterTool params;
    private static StreamGraph graph;
    private static List<Transformation<?>> transformations;
    private static ZoneLevelGraph.Attached<WaterReading> attached;

    @BeforeAll
    static void build() throws Exception {
        params = ParameterTool.fromPropertiesFile("src/main/resources/demo.properties")
                .mergeWith(ParameterTool.fromMap(Map.of("run.id", "graph-test")));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(8);
        WaterReading reading = new WaterReading();
        reading.setDeviceId("P-017-1");
        reading.setZoneId("017");
        var readings = env.fromData(reading).uid("test-readings").name("test-readings");
        var ceiling = env.fromData(new ProvenanceControlMessage(ProvenanceLevel.DETAILED))
                .uid("test-ceiling").name("test-ceiling").setParallelism(1);
        attached = ZoneLevelGraph.attach(env, readings, ceiling, params, Map.of("017", 2), Map.of("017", 3));
        attached.stamped().keyBy(new Zone()).sinkTo(new DiscardingSink<>()).uid("test-window").name("test-window");
        attached.bookEvents().sinkTo(new DiscardingSink<>()).uid("test-book").name("test-book");
        transformations = new ArrayList<>(env.getTransformations());
        graph = env.getStreamGraph(false);
    }

    private static final class Zone implements KeySelector<WaterReading, String> {
        @Override
        public String getKey(WaterReading value) {
            return value.getZoneId();
        }
    }

    private static StreamNode node(String uid) {
        return graph.getStreamNodes().stream()
                .filter(n -> uid.equals(n.getTransformationUID()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no node with uid " + uid));
    }

    private static Transformation<?> transformation(String uid) {
        List<Transformation<?>> open = new ArrayList<>(transformations);
        while (!open.isEmpty()) {
            Transformation<?> t = open.remove(open.size() - 1);
            if (uid.equals(t.getUid())) {
                return t;
            }
            open.addAll(t.getInputs());
        }
        throw new AssertionError("no transformation with uid " + uid);
    }

    private static String uidOf(int id) {
        return graph.getStreamNode(id).getTransformationUID();
    }

    @Test
    void theFourContractUidsAreVerticesNamedAsTheirUid() {
        for (String uid : List.of("zone-watch-kafka-source", "zone-level-combiner", "zone-level-stamp",
                "zone-level-kafka-sink")) {
            String name = node(uid).getOperatorName();
            assertTrue(name.equals(uid) || name.equals("Source: " + uid) || name.startsWith(uid + ": "),
                    uid + " is named " + name);
        }
    }

    @Test
    void theCombiningNodeHasParallelismAndMaxParallelismOne() {
        StreamNode combiner = node("zone-level-combiner");
        assertEquals(1, combiner.getParallelism());
        assertEquals(1, transformation("zone-level-combiner").getMaxParallelism());
        List<String> inputs = new ArrayList<>();
        for (StreamEdge edge : combiner.getInEdges()) {
            inputs.add(uidOf(edge.getSourceId()));
        }
        assertTrue(inputs.containsAll(List.of("test-ceiling", "zone-watch-kafka-source")), inputs.toString());
        assertEquals(1, node("zone-level-kafka-sink").getParallelism());
    }

    @Test
    void theStampTakesThePlanBroadcastAndStandsBeforeTheKeyBy() {
        StreamNode stamp = node("zone-level-stamp");
        boolean broadcastPlan = false;
        boolean readings = false;
        for (StreamEdge edge : stamp.getInEdges()) {
            String source = uidOf(edge.getSourceId());
            if ("zone-level-combiner".equals(source)) {
                assertInstanceOf(BroadcastPartitioner.class, edge.getPartitioner());
                broadcastPlan = true;
            }
            readings |= "test-readings".equals(source);
        }
        assertTrue(broadcastPlan && readings);
        assertEquals(8, stamp.getParallelism());

        StreamEdge out = stamp.getOutEdges().stream()
                .filter(e -> "test-window".equals(uidOf(e.getTargetId())))
                .findFirst().orElseThrow();
        assertInstanceOf(KeyGroupStreamPartitioner.class, out.getPartitioner());
        assertEquals(stamp.getId(), attached.stamped().getId());
    }

    @Test
    void theJournalAndTheBookEventsLeaveTheCombiningNode() {
        assertEquals(TypeInformation.of(ZoneBookEvent.class), attached.bookEvents().getType());
        assertEquals(List.of("zone-level-combiner"),
                node("zone-level-kafka-sink").getInEdges().stream().map(e -> uidOf(e.getSourceId())).toList());
        assertEquals(List.of("zone-level-combiner"),
                node("test-book").getInEdges().stream().map(e -> uidOf(e.getSourceId())).toList());
    }

    @Test
    void settingsReadTheLevelKeysOfTheProperties() {
        ZoneLevelSettings settings = ZoneLevelSettings.fromParams(params);
        assertEquals(5, settings.getMaxDetailed());
        assertEquals("control.zone-watch", settings.getWatchTopic());
        assertEquals("output.zone-level", settings.getChangeTopic());
        assertEquals("zone-level-stamp", params.get("storage.control.target.operator.name"));
        assertEquals("control-source,zone-watch-kafka-source,zone-level-combiner",
                params.get("control.probe.exclude.operators"));
    }

    @Test
    void aWatchMessageThatIsNotJsonIsSkipped() throws Exception {
        var deserializer = new ZoneLevelGraph.WatchEventDeserializer();
        assertEquals(null, deserializer.deserialize("not json".getBytes()));
        ZoneWatchEvent event = deserializer.deserialize(
                "{\"zoneId\":\"017\",\"action\":\"WATCH\",\"reason\":\"PRESSURE_DROP\",\"at\":5,\"source\":\"job\"}"
                        .getBytes());
        assertEquals("017", event.getZoneId());
        assertEquals("WATCH", event.getAction());
    }
}
