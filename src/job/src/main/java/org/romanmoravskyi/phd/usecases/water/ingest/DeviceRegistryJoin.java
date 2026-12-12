package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;
import org.romanmoravskyi.phd.usecases.water.model.MeasurementSpec;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

/**
 * Stage 2: joins a reading with the registry row of its device. Both inputs are keyed by {@code deviceId}. The
 * state holds the newest row per device, and a reading takes the row that is in the state when the reading
 * arrives, so a new version applies from the next reading on. It uses no timers and no event time (the only
 * watermarks in the job are the drain signals of the level stamp).
 *
 * <p>A reading with no registry row, or whose row has no measurement of the reading's kind, is dropped and counted
 * in {@code readingsWithoutRegistry}. A row with a lower version than the stored one is ignored.
 */
public class DeviceRegistryJoin extends KeyedCoProcessFunction<String, WaterReading, DeviceRecord, WaterReading> {

    private static final long serialVersionUID = 1L;

    private transient ValueState<DeviceRecord> registry;
    private transient Counter readingsWithoutRegistry;
    private transient long dropped;

    @Override
    public void open(Configuration parameters) {
        registry = getRuntimeContext().getState(new ValueStateDescriptor<>("device-registry-row", DeviceRecord.class));
        readingsWithoutRegistry = getRuntimeContext().getMetricGroup().counter("readingsWithoutRegistry");
    }

    @Override
    public void processElement1(WaterReading reading, Context ctx, Collector<WaterReading> out) throws Exception {
        DeviceRecord row = registry.value();
        MeasurementSpec spec = row == null ? null : row.measurement(reading.getKind());
        if (spec == null) {
            readingsWithoutRegistry.inc();
            dropped++;
            return;
        }
        reading.setTypeId(row.getTypeId());
        reading.setDistrictId(row.getDistrictId());
        reading.setZoneId(row.getZoneId());
        reading.setSectionId(row.getSectionId());
        reading.setSerialNumber(row.getSerialNumber());
        reading.setRegistryVersion(row.getVersion());
        reading.setRegistryValidFrom(row.getValidFrom());
        reading.setCalibrationOffset(row.getCalibrationOffset());
        reading.setUnit(spec.getUnit());
        reading.setFactor(spec.getFactor());
        reading.setMin(spec.getMin());
        reading.setMax(spec.getMax());
        out.collect(reading);
    }

    /** Readings dropped by this instance so far (the counter's value, readable in tests). */
    long droppedCount() {
        return dropped;
    }

    @Override
    public void processElement2(DeviceRecord record, Context ctx, Collector<WaterReading> out) throws Exception {
        DeviceRecord stored = registry.value();
        if (stored == null || record.getVersion() >= stored.getVersion()) {
            registry.update(record);
        }
    }
}
