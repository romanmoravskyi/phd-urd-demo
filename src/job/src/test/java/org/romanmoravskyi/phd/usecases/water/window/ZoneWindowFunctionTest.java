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
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.level.ZoneWatchEvent;
import org.romanmoravskyi.phd.usecases.water.model.ZoneAlert;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.romanmoravskyi.phd.usecases.water.model.ZoneWindowResult;
import org.romanmoravskyi.phd.usecases.water.provenance.ProvenanceDocument;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.pressureId;
import static org.romanmoravskyi.phd.usecases.water.window.WindowTestData.reading;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class ZoneWindowFunctionTest {

    private static final long START = 60_000L;
    private static final long END = 120_000L;

    /** Runs the function on one window and records, in order, what leaves it and by which output. */
    private static final class Run {
        final List<String> order = new ArrayList<>();
        final List<ZoneWindowResult> results = new ArrayList<>();
        final Map<String, ValueState<?>> states = new HashMap<>();

        void process(ZoneWindowFunction function, ZoneWindowAccumulator window) throws Exception {
            Collector<ZoneWindowResult> out = new Collector<>() {
                @Override
                public void collect(ZoneWindowResult r) {
                    order.add("RESULT");
                    results.add(r);
                }

                @Override
                public void close() {
                }
            };
            function.process("017", new FakeContext(), List.of(window), out);
        }

        final class FakeContext extends org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction<
                ZoneWindowAccumulator, ZoneWindowResult, String, TimeWindow>.Context {

            FakeContext() {
                new ZoneWindowFunction("run-1").super();
            }

            @Override
            public TimeWindow window() {
                return new TimeWindow(START, END);
            }

            @Override
            public long currentProcessingTime() {
                return END;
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
                        return (ValueState<T>) states.computeIfAbsent(d.getName(), n -> new ValueState<T>() {
                            T held;

                            @Override
                            public T value() {
                                return held;
                            }

                            @Override
                            public void update(T value) {
                                held = value;
                            }

                            @Override
                            public void clear() {
                                held = null;
                            }
                        });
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
            }
        }
    }

    private static ZoneWindowAccumulator window(WaterLevel level) {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        for (int n = 0; n < 7; n++) {
            aggregate.add(reading(pressureId(n), "pressure", 4.0, level, 5), acc);
        }
        aggregate.add(reading("F-017", "flow", 120, level, 5), acc);
        return acc;
    }

    @Test
    public void outputsComeInTheOrderWatchAlertResultDocuments() throws Exception {
        ZoneWindowFunction stub = new ZoneWindowFunction("run-1") {
            @Override
            protected Evaluation evaluate(ZoneWindowAccumulator window, ZoneWindowResult result, ZoneState state) {
                Evaluation e = new Evaluation();
                e.watch.add(new ZoneWatchEvent());
                e.alerts.add(new ZoneAlert());
                e.alerts.add(new ZoneAlert());
                return e;
            }

            @Override
            protected List<ProvenanceDocument> documents(ZoneWindowAccumulator window, ZoneWindowResult result,
                                                         ZoneState state) {
                return List.of(new ProvenanceDocument(), new ProvenanceDocument(), new ProvenanceDocument());
            }
        };
        Run run = new Run();
        run.process(stub, window(WaterLevel.DETAILED));
        assertEquals(run.order, List.of("watch", "alerts", "alerts", "RESULT", "provenance", "provenance", "provenance"));
    }

    @Test
    public void aQuietWindowGivesOnlyTheResultAndTheDocument() throws Exception {
        Run run = new Run();
        run.process(new ZoneWindowFunction("run-1"), window(WaterLevel.CONTEXT));
        assertEquals(run.order, List.of("RESULT", "provenance"));
        ZoneWindowResult r = run.results.get(0);
        assertEquals(r.getRunId(), "run-1");
        assertEquals(r.getZoneId(), "017");
        assertEquals(r.getDistrictId(), "02");
        assertEquals(r.getLevel(), "CONTEXT");
        assertEquals(r.getWindowStart(), START);
        assertEquals(r.getWindowEnd(), END);
        assertEquals(r.id(), "run-1-017-120000");
        assertEquals(r.getSensorsTotal(), 7);
        assertEquals(r.getSensorsUsable(), 7);
        assertEquals(r.getZoneMean(), 4.0, 1e-9);
        assertEquals(r.getInletFlow(), 120.0, 1e-9);
        assertEquals(r.getDevices().size(), 8);
        assertTrue(r.getCauses().isEmpty());
        assertTrue(r.getConditionsMet().isEmpty());
    }

    @Test
    public void everyLevelGivesAResultIncludingNone() throws Exception {
        for (WaterLevel level : WaterLevel.values()) {
            Run run = new Run();
            run.process(new ZoneWindowFunction("run-1"), window(level));
            assertEquals(run.results.size(), 1);
            assertEquals(run.results.get(0).getLevel(), level.name());
        }
    }

    @Test
    public void zoneStateCountsWindows() throws Exception {
        List<Integer> seen = new ArrayList<>();
        ZoneWindowFunction spy = new ZoneWindowFunction("run-1") {
            @Override
            protected Evaluation evaluate(ZoneWindowAccumulator window, ZoneWindowResult result, ZoneState state) {
                seen.add(state.getWindowCount());
                return new Evaluation();
            }
        };
        Run run = new Run();
        run.process(spy, window(WaterLevel.CONTEXT));
        run.process(spy, window(WaterLevel.CONTEXT));
        assertEquals(seen, List.of(1, 2));
    }

    @Test
    public void resultHasExactlyTheFieldsOfContract75() throws Exception {
        Run run = new Run();
        run.process(new ZoneWindowFunction("run-1"), window(WaterLevel.CONTEXT));
        JsonNode json = new ObjectMapper().valueToTree(run.results.get(0));
        Set<String> expected = new TreeSet<>(List.of("zoneId", "districtId", "runId", "level", "windowStart",
                "windowEnd", "zoneMean", "inletFlow", "sensorsUsable", "sensorsTotal", "baselineMean", "dropPct",
                "flowRisePct", "causes", "conditionsMet", "devices"));
        Set<String> actual = new TreeSet<>();
        json.fieldNames().forEachRemaining(actual::add);
        assertEquals(actual, expected);

        Set<String> deviceExpected = new TreeSet<>(List.of("deviceId", "kind", "avg", "min", "max", "count", "flags"));
        Set<String> deviceActual = new TreeSet<>();
        json.get("devices").get(0).fieldNames().forEachRemaining(deviceActual::add);
        assertEquals(deviceActual, deviceExpected);
        Set<String> flags = new TreeSet<>();
        json.get("devices").get(0).get("flags").fieldNames().forEachRemaining(flags::add);
        assertEquals(flags, Set.of("range"));
    }

    @Test
    public void resultCarriesDeviceRangeCounts() throws Exception {
        ZoneWindowAggregate aggregate = new ZoneWindowAggregate();
        ZoneWindowAccumulator acc = aggregate.createAccumulator();
        WaterReading bad = WindowTestData.unusable(reading("P-017-3", "pressure", 99, WaterLevel.CONTEXT, 1));
        aggregate.add(reading("P-017-3", "pressure", 4.0, WaterLevel.CONTEXT, 1), acc);
        aggregate.add(bad, acc);
        Run run = new Run();
        run.process(new ZoneWindowFunction("run-1"), acc);
        ZoneWindowResult.Device d = run.results.get(0).getDevices().get(0);
        assertEquals(d.getCount(), 2);
        assertEquals(d.getFlags().get("range"), Integer.valueOf(1));
        assertEquals(d.getAvg(), 4.0, 1e-9);
    }
}
