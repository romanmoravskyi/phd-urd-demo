package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.SenMLPack;
import org.romanmoravskyi.phd.common.model.SenMLRecord;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.water.level.ZoneStamped;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class WaterPackDecoderTest {

    static SenMLPack pack(String device, long packTimestamp, String kind, String rawUnit, double raw) {
        SenMLRecord record = new SenMLRecord();
        record.setN(kind);
        record.setU(rawUnit);
        record.setV(raw);
        record.setT(0.0);
        record.setBn(device + "/");
        record.setBt(packTimestamp / 1000);
        record.setBver(10);
        SenMLPack pack = new SenMLPack();
        pack.setMeterId(device);
        pack.setPackTimestamp(packTimestamp);
        pack.setRecords(List.of(record));
        return pack;
    }

    private static List<WaterReading> decode(SenMLPack pack) {
        List<WaterReading> out = new ArrayList<>();
        new WaterPackDecoder().flatMap(pack, new Collector<>() {
            @Override
            public void collect(WaterReading record) {
                out.add(record);
            }

            @Override
            public void close() {
            }
        });
        return out;
    }

    @Test
    public void packBecomesOneReadingWithKindUnitAndPackId() {
        List<WaterReading> out = decode(pack("P-017-5", 1_796_256_001_000L, "pressure", "Pa", 400_000.0));
        assertEquals(out.size(), 1);
        WaterReading r = out.get(0);
        assertEquals(r.getDeviceId(), "P-017-5");
        assertEquals(r.getKind(), "pressure");
        assertEquals(r.getRawUnit(), "Pa");
        assertEquals(r.getRawValue(), 400_000.0);
        assertEquals(r.getPackId(), "P-017-5/1796256001000");
        assertEquals(r.getPackIndex(), 0);
        assertEquals(r.getTimestamp(), 1_796_256_001_000L);
        assertTrue(r.getReceivedAt() > 0);
    }

    @Test
    public void uidIsUniqueForAll480DevicesAtOneTime() {
        long time = 1_796_256_001_000L;
        Set<Long> uids = new HashSet<>();
        for (int zone = 1; zone <= 60; zone++) {
            String z = String.format("%03d", zone);
            List<String> devices = new ArrayList<>();
            devices.add("F-" + z);
            for (int place = 0; place <= 6; place++) {
                devices.add("P-" + z + "-" + place);
            }
            for (String device : devices) {
                boolean flow = device.startsWith("F");
                List<WaterReading> out = decode(pack(device, time, flow ? "flow" : "pressure", flow ? "l/s" : "Pa", 1.0));
                assertEquals(out.size(), 1, device);
                uids.add(out.get(0).getUid());
            }
        }
        assertEquals(uids.size(), 480);
    }

    @Test
    public void uidIsDeterministicAndFollowsTheTimestamp() {
        long a = decode(pack("F-017", 5_000L, "flow", "l/s", 1.0)).get(0).getUid();
        long b = decode(pack("F-017", 5_000L, "flow", "l/s", 2.0)).get(0).getUid();
        long c = decode(pack("F-017", 7_000L, "flow", "l/s", 1.0)).get(0).getUid();
        assertEquals(a, b);
        assertEquals(a, 5_000L * 1024L + 17L * 8L);
        assertTrue(c > a);
        assertEquals(WaterPackDecoder.deviceNumber("P-017-0"), 17L * 8L + 1L);
        assertEquals(WaterPackDecoder.deviceNumber("P-017-6"), 17L * 8L + 7L);
    }

    @Test
    public void unknownDeviceNameAndEmptyRecordGiveNoReading() {
        assertTrue(decode(pack("M-001", 1_000L, "pressure", "Pa", 1.0)).isEmpty());
        SenMLPack empty = pack("F-001", 1_000L, "flow", "l/s", 1.0);
        empty.getRecords().get(0).setV(null);
        assertTrue(decode(empty).isEmpty());
    }

    @Test
    public void waterReadingIsZoneStampedAndNotAUrdTuple() {
        assertTrue(ZoneStamped.class.isAssignableFrom(WaterReading.class));
        assertFalse(UrdTuple.class.isAssignableFrom(WaterReading.class));
    }

    @Test
    public void javaSerializationRoundTrips() throws Exception {
        WaterReading r = decode(pack("P-017-5", 1_796_256_001_000L, "pressure", "Pa", 400_000.0)).get(0);
        r.setZoneId("017");
        r.setFactor(0.00001);
        r.setFlag(WaterReading.FLAG_OK);
        r.setChangeSeq(3L);
        r.setEpisodeSeq(2);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(r);
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            WaterReading back = (WaterReading) in.readObject();
            assertEquals(back.getUid(), r.getUid());
            assertEquals(back.getPackId(), r.getPackId());
            assertEquals(back.getZoneId(), "017");
            assertEquals(back.getFactor(), 0.00001);
            assertEquals(back.getFlag(), "OK");
            assertEquals(back.getChangeSeq(), 3L);
            assertEquals(back.getEpisodeSeq(), 2);
        }
    }
}
