package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;
import org.romanmoravskyi.phd.usecases.water.model.MeasurementSpec;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class DeviceRegistryJoinTest {

    private static KeyedTwoInputStreamOperatorTestHarness<String, WaterReading, DeviceRecord, WaterReading> harness(DeviceRegistryJoin join)
            throws Exception {
        var h = new KeyedTwoInputStreamOperatorTestHarness<String, WaterReading, DeviceRecord, WaterReading>(
                new KeyedCoProcessOperator<>(join),
                WaterReading::getDeviceId, DeviceRecord::getDeviceId, BasicTypeInfo.STRING_TYPE_INFO);
        h.setup();
        h.open();
        return h;
    }

    private static DeviceRecord row(String device, int version, String section, double offset) {
        DeviceRecord r = new DeviceRecord();
        r.setDeviceId(device);
        r.setTypeId("PT-NET");
        r.setDistrictId("02");
        r.setZoneId("017");
        r.setSectionId(section);
        r.setSerialNumber("SN-1");
        r.setCalibrationOffset(offset);
        r.setVersion(version);
        r.setValidFrom(1000L * version);
        r.setActive(true);
        r.setMeasurements(List.of(new MeasurementSpec("pressure", "Pa", "bar", 0.00001, 0, 16)));
        return r;
    }

    private static WaterReading reading(String device, String kind, long timestamp) {
        WaterReading r = new WaterReading();
        r.setDeviceId(device);
        r.setKind(kind);
        r.setTimestamp(timestamp);
        r.setRawValue(400_000.0);
        return r;
    }

    private static List<WaterReading> readings(KeyedTwoInputStreamOperatorTestHarness<String, WaterReading, DeviceRecord, WaterReading> h) {
        List<WaterReading> out = new ArrayList<>();
        for (Object o : h.getOutput()) {
            if (o instanceof StreamRecord<?> record) {
                out.add((WaterReading) record.getValue());
            }
        }
        return out;
    }

    @Test
    public void readingTakesTheRowFieldsAndTheMeasurement() throws Exception {
        var h = harness(new DeviceRegistryJoin());
        h.processElement2(new StreamRecord<>(row("P-017-5", 41, "017-2", 0.02)));
        h.processElement1(new StreamRecord<>(reading("P-017-5", "pressure", 1)));
        WaterReading r = readings(h).get(0);
        assertEquals(r.getTypeId(), "PT-NET");
        assertEquals(r.getDistrictId(), "02");
        assertEquals(r.getZoneId(), "017");
        assertEquals(r.getSectionId(), "017-2");
        assertEquals(r.getSerialNumber(), "SN-1");
        assertEquals(r.getRegistryVersion(), 41);
        assertEquals(r.getRegistryValidFrom(), 41_000L);
        assertEquals(r.getCalibrationOffset(), 0.02);
        assertEquals(r.getUnit(), "bar");
        assertEquals(r.getFactor(), 0.00001);
        assertEquals(r.getMin(), 0.0);
        assertEquals(r.getMax(), 16.0);
    }

    @Test
    public void newVersionApplicableFromTheNextReading() throws Exception {
        var h = harness(new DeviceRegistryJoin());
        h.processElement2(new StreamRecord<>(row("P-017-5", 41, "017-2", 0.02)));
        h.processElement1(new StreamRecord<>(reading("P-017-5", "pressure", 1)));
        h.processElement2(new StreamRecord<>(row("P-017-5", 42, "017-3", 0.03)));
        h.processElement1(new StreamRecord<>(reading("P-017-5", "pressure", 2)));
        // a late older row does not roll the state back
        h.processElement2(new StreamRecord<>(row("P-017-5", 41, "017-2", 0.02)));
        h.processElement1(new StreamRecord<>(reading("P-017-5", "pressure", 3)));
        List<WaterReading> out = readings(h);
        assertEquals(out.size(), 3);
        assertEquals(out.get(0).getRegistryVersion(), 41);
        assertEquals(out.get(0).getSectionId(), "017-2");
        assertEquals(out.get(1).getRegistryVersion(), 42);
        assertEquals(out.get(1).getSectionId(), "017-3");
        assertEquals(out.get(1).getCalibrationOffset(), 0.03);
        assertEquals(out.get(2).getRegistryVersion(), 42);
    }

    @Test
    public void readingWithoutRowIsDroppedAndCounted() throws Exception {
        DeviceRegistryJoin join = new DeviceRegistryJoin();
        var h = harness(join);
        h.processElement1(new StreamRecord<>(reading("P-017-5", "pressure", 1)));
        h.processElement2(new StreamRecord<>(row("P-017-5", 41, "017-2", 0.0)));
        h.processElement1(new StreamRecord<>(reading("P-017-5", "flow", 2)));     // kind the type does not report
        h.processElement1(new StreamRecord<>(reading("P-017-6", "pressure", 3))); // another device, no row
        assertTrue(readings(h).isEmpty());
        assertEquals(join.droppedCount(), 3L);
    }

    @Test
    public void rowsAreKeptPerDevice() throws Exception {
        var h = harness(new DeviceRegistryJoin());
        h.processElement2(new StreamRecord<>(row("P-017-5", 41, "017-2", 0.0)));
        h.processElement2(new StreamRecord<>(row("P-017-6", 41, "017-3", 0.0)));
        h.processElement1(new StreamRecord<>(reading("P-017-6", "pressure", 1)));
        h.processElement1(new StreamRecord<>(reading("P-017-5", "pressure", 2)));
        List<WaterReading> out = readings(h);
        assertEquals(out.get(0).getSectionId(), "017-3");
        assertEquals(out.get(1).getSectionId(), "017-2");
    }
}
