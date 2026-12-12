package org.romanmoravskyi.phd.usecases.water.window;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.AggregatingState;
import org.apache.flink.api.common.state.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReducingState;
import org.apache.flink.api.common.state.ReducingStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.level.ZoneWatchEvent;
import org.romanmoravskyi.phd.usecases.water.model.ZoneAlert;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocument;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.pressureId;
import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.reading;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/** WATCH, RELEASE and the alerts of the window function on sequences of windows, and the order of its outputs. */
public class ZoneWindowEventsTest {

    /** Feeds windows of one minute, one after another, to one function and keeps what leaves it. */
    private static final class Harness {
        final ZoneWindowFunction function = new ZoneWindowFunction("run-1");
        ValueState<ZoneState> state;
        long start;
        /** What left in the last window, in order: tag ids and {@code RESULT}. */
        final List<String> order = new ArrayList<>();
        final List<ZoneWatchEvent> watch = new ArrayList<>();
        final List<ZoneAlert> alerts = new ArrayList<>();
        final List<ProvenanceDocument> documents = new ArrayList<>();
        ZoneWindowResult result;

        void process(ZoneWindowAccumulator window) throws Exception {
            order.clear();
            watch.clear();
            alerts.clear();
            documents.clear();
            TimeWindow time = new TimeWindow(start, start + 60_000);
            start += 60_000;
            function.process("017", new FakeContext(time), List.of(window), new Collector<>() {
                @Override
                public void collect(ZoneWindowResult r) {
                    order.add("RESULT");
                    result = r;
                }

                @Override
                public void close() {
                }
            });
        }

        final class FakeContext extends ProcessWindowFunction<
                ZoneWindowAccumulator, ZoneWindowResult, String, TimeWindow>.Context {

            private final TimeWindow time;

            FakeContext(TimeWindow time) {
                new ZoneWindowFunction("run-1").super();
                this.time = time;
            }

            @Override
            public TimeWindow window() {
                return time;
            }

            @Override
            public long currentProcessingTime() {
                return time.getEnd();
            }

            @Override
            public long currentWatermark() {
                return Long.MIN_VALUE;
            }

            @Override
            public KeyedStateStore windowState() {
                throw new UnsupportedOperationException();
            }

            @Override
            public KeyedStateStore globalState() {
                return new KeyedStateStore() {
                    @Override
                    @SuppressWarnings("unchecked")
                    public <T> ValueState<T> getState(ValueStateDescriptor<T> d) {
                        if (state == null) {
                            state = new ValueState<>() {
                                ZoneState held;

                                @Override
                                public ZoneState value() {
                                    return held;
                                }

                                @Override
                                public void update(ZoneState value) {
                                    held = value;
                                }

                                @Override
                                public void clear() {
                                    held = null;
                                }
                            };
                        }
                        return (ValueState<T>) state;
                    }

                    @Override
                    public <T> ListState<T> getListState(ListStateDescriptor<T> d) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public <T> ReducingState<T> getReducingState(ReducingStateDescriptor<T> d) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public <I, A, O> AggregatingState<I, O> getAggregatingState(AggregatingStateDescriptor<I, A, O> d) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public <UK, UV> MapState<UK, UV> getMapState(MapStateDescriptor<UK, UV> d) {
                        throw new UnsupportedOperationException();
                    }
                };
            }

            @Override
            public <X> void output(OutputTag<X> tag, X value) {
                order.add(tag.getId());
                if (value instanceof ZoneWatchEvent e) {
                    watch.add(e);
                } else if (value instanceof ZoneAlert a) {
                    alerts.add(a);
                } else if (value instanceof ProvenanceDocument p) {
                    documents.add(p);
                }
            }
        }

        ZoneState zoneState() throws Exception {
            return state.value();
        }
    }

    private static ZoneWindowAccumulator window(double[] factors, double flow, WaterLevel level) {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        for (int s = 0; s < 7; s++) {
            aggregate.add(reading(pressureId(s), "pressure", (4.0 + 0.01 * s) * factors[s], level, 5), acc);
        }
        aggregate.add(reading("F-017", "flow", 120 * flow, level, 5), acc);
        return acc;
    }

    private static ZoneWindowAccumulator normal(WaterLevel level) {
        return window(new double[] {1, 1, 1, 1, 1, 1, 1}, 1.0, level);
    }

    private static ZoneWindowAccumulator burst(WaterLevel level) {
        return window(new double[] {0.90, 0.90, 0.90, 0.70, 0.70, 0.90, 0.90}, 1.40, level);
    }

    private static Harness warmed() throws Exception {
        Harness h = new Harness();
        for (int i = 0; i < 5; i++) {
            h.process(normal(WaterLevel.CONTEXT));
            assertTrue(h.watch.isEmpty());
            assertTrue(h.alerts.isEmpty());
        }
        return h;
    }

    private static List<String> causes(List<ZoneAlert> alerts) {
        List<String> out = new ArrayList<>();
        for (ZoneAlert a : alerts) {
            out.add(a.getCause());
        }
        return out;
    }

    @Test
    public void burstGivesOneAlertPerCauseWatchOnlyWithACauseAndOneReleaseAfterThreeCleanWindows() throws Exception {
        Harness h = warmed();

        h.process(burst(WaterLevel.CONTEXT));
        assertEquals(causes(h.alerts), List.of("PRESSURE_DROP"));
        assertEquals(h.watch.size(), 1);
        ZoneWatchEvent watch = h.watch.get(0);
        assertEquals(watch.getAction(), "WATCH");
        assertEquals(watch.getReason(), "PRESSURE_DROP");
        assertEquals(watch.getZoneId(), "017");
        assertEquals(watch.getDistrictId(), "02");
        assertNull(watch.getIncidentId());
        assertNull(watch.getCloseReason());
        assertEquals(watch.getSource(), "job");
        assertEquals(watch.getAt(), h.result.getWindowEnd());

        h.process(burst(WaterLevel.DETAILED));
        assertEquals(causes(h.alerts), List.of("SENSOR_DEVIATION"));
        assertEquals(h.watch.size(), 1);
        assertEquals(h.watch.get(0).getReason(), "PRESSURE_DROP");

        h.process(burst(WaterLevel.DETAILED));
        assertTrue(h.alerts.isEmpty(), "repeats are counted, not sent");
        assertEquals(h.watch.size(), 1);
        assertEquals(h.zoneState().getAlerts().getOpen().get("PRESSURE_DROP").getRepeatCount(), 2);
        assertEquals(h.zoneState().getAlerts().getOpen().get("SENSOR_DEVIATION").getRepeatCount(), 1);

        h.process(normal(WaterLevel.DETAILED));
        assertTrue(h.watch.isEmpty(), "no WATCH while an alert is open without its condition");
        h.process(normal(WaterLevel.DETAILED));
        assertTrue(h.watch.isEmpty());

        h.process(normal(WaterLevel.DETAILED));
        assertEquals(h.watch.size(), 1);
        ZoneWatchEvent release = h.watch.get(0);
        assertEquals(release.getAction(), "RELEASE");
        assertEquals(release.getReason(), "CLEAN_WINDOWS");
        assertNull(release.getDistrictId());
        assertNull(release.getIncidentId());
        assertEquals(release.getSource(), "job");
        assertTrue(h.zoneState().getAlerts().getOpen().isEmpty());
        JsonNode zone = zoneDocument(h);
        assertEquals(zone.get("suppression").size(), 2);
        assertEquals(zone.get("suppression").get(0).get("decision").asText(), "CLEARED");

        for (int i = 0; i < 4; i++) {
            h.process(normal(WaterLevel.CONTEXT));
            assertTrue(h.watch.isEmpty(), "one RELEASE only");
            assertTrue(h.alerts.isEmpty());
        }
    }

    @Test
    public void outputsLeaveInTheOrderWatchAlertResultDocuments() throws Exception {
        Harness h = warmed();
        h.process(burst(WaterLevel.DETAILED));
        List<String> expected = new ArrayList<>(List.of("watch", "alerts", "RESULT"));
        for (int i = 0; i < 9; i++) {
            expected.add("provenance");
        }
        assertEquals(h.order, expected);
        JsonNode zone = zoneDocument(h);
        assertEquals(zone.get("rule").get("causes").toString(), "[\"PRESSURE_DROP\"]");
        assertEquals(zone.get("suppression").get(0).get("decision").asText(), "OPENED");
        assertEquals(zone.get("rule").get("consecutive").get("PRESSURE_DROP").asInt(), 1);
    }

    @Test
    public void theAlertCarriesTheFieldsOfContract34() throws Exception {
        Harness h = warmed();
        h.process(burst(WaterLevel.CONTEXT));
        ZoneAlert alert = h.alerts.get(0);
        long end = h.result.getWindowEnd();
        assertEquals(alert.getAlertId(), "al-z017-" + end + "-PRESSURE_DROP");
        assertEquals(alert.getZoneId(), "017");
        assertEquals(alert.getDistrictId(), "02");
        assertEquals(alert.getWindowStart(), end - 60_000);
        assertEquals(alert.getWindowEnd(), end);
        assertEquals(alert.getThreshold(), 15.0);
        assertEquals(alert.getSensorsDropped().size(), 7);
        assertEquals(alert.getSensorsUsable(), 7);
        assertEquals(alert.getSensorsTotal(), 7);
        assertEquals(alert.getRuleVersion(), 1);
        assertEquals(alert.getLevel(), "CONTEXT");
        assertEquals(alert.getAt(), end);
        assertTrue(alert.getDeviationPct() < -20);
        assertEquals(alert.getDropPct(), h.result.getDropPct());

        JsonNode json = new ObjectMapper().valueToTree(alert);
        Set<String> actual = new TreeSet<>();
        json.fieldNames().forEachRemaining(actual::add);
        assertEquals(actual, new TreeSet<>(List.of("alertId", "zoneId", "districtId", "cause", "windowStart",
                "windowEnd", "zoneMean", "baselineMean", "dropPct", "flowRisePct", "deviationPct", "threshold",
                "sensorsUsable", "sensorsTotal", "sensorsDropped", "ruleVersion", "level", "at")));
        Set<String> dropped = new TreeSet<>();
        json.get("sensorsDropped").get(0).fieldNames().forEachRemaining(dropped::add);
        assertEquals(dropped, Set.of("deviceId", "dropPct"));
    }

    @Test
    public void aRepeatMarksTheContextDocumentSuppressed() throws Exception {
        Harness h = warmed();
        h.process(burst(WaterLevel.CONTEXT));
        assertEquals(source(h.documents.get(0)).get("suppressed").asBoolean(), false);
        h.process(burst(WaterLevel.CONTEXT));
        assertEquals(source(h.documents.get(0)).get("suppressed").asBoolean(), true);
        assertEquals(source(h.documents.get(0)).get("rule").get("ruleVersion").asInt(), 1);
    }

    @Test
    public void theResultCarriesTheRuleFields() throws Exception {
        Harness h = warmed();
        h.process(burst(WaterLevel.NONE));
        assertEquals(h.result.getCauses(), List.of("PRESSURE_DROP"));
        assertEquals(h.result.getConditionsMet(), List.of("PRESSURE_DROP", "SENSOR_DEVIATION"));
        assertEquals(h.result.getBaselineMean(), 4.03, 1e-9);
        assertTrue(h.result.getDropPct() >= 15);
        assertTrue(h.result.getFlowRisePct() >= 30);
        assertTrue(h.documents.isEmpty());
        assertEquals(h.watch.size(), 1, "the rule runs at every level, NONE included");
    }

    private static JsonNode zoneDocument(Harness h) {
        return source(h.documents.get(h.documents.size() - 1));
    }

    private static JsonNode source(ProvenanceDocument document) {
        ObjectMapper json = new ObjectMapper();
        return json.valueToTree((Map<String, Object>) document.getSource());
    }
}
