package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.SenMLPack;
import org.romanmoravskyi.phd.common.model.SenMLRecord;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Stage 1: one SenML pack of a device becomes its readings (contract 3.6: one record per pack, {@code n} the kind,
 * {@code u} the raw unit, {@code v} the raw value).
 *
 * <p>The timestamp is {@code packTimestamp + round(t * 1000)}. The {@code uid} is
 * {@code timestamp * 1024 + deviceNumber}, with {@code deviceNumber = zone * 8 + place}: place 0 is the inlet flow
 * meter {@code F-017}, places 1 to 7 are {@code P-017-0} to {@code P-017-6}. It is deterministic and unique for
 * the 480 devices (zones 1 to 60) at a given time. A pack whose device name does not follow these names, and a
 * record without a name or a value, give no reading.
 */
public class WaterPackDecoder implements FlatMapFunction<SenMLPack, WaterReading> {

    private static final long serialVersionUID = 1L;

    private static final Pattern FLOW = Pattern.compile("F-(\\d{3})");
    private static final Pattern PRESSURE = Pattern.compile("P-(\\d{3})-([0-6])");

    @Override
    public void flatMap(SenMLPack pack, Collector<WaterReading> out) {
        if (pack == null || pack.getRecords() == null || pack.getMeterId() == null) {
            return;
        }
        String deviceId = pack.getMeterId().toString();
        long number = deviceNumber(deviceId);
        if (number < 0) {
            return;
        }
        long receivedAt = System.currentTimeMillis();
        List<SenMLRecord> records = pack.getRecords();
        for (int index = 0; index < records.size(); index++) {
            SenMLRecord record = records.get(index);
            if (record.getN() == null || record.getV() == null) {
                continue;
            }
            double offsetSeconds = record.getT() != null ? record.getT() : 0.0;
            long timestamp = pack.getPackTimestamp() + Math.round(offsetSeconds * 1000.0);

            WaterReading reading = new WaterReading();
            reading.setUid(uid(timestamp, number));
            reading.setDeviceId(deviceId);
            reading.setPackId(deviceId + "/" + pack.getPackTimestamp());
            reading.setPackIndex(index);
            reading.setTimestamp(timestamp);
            reading.setReceivedAt(receivedAt);
            reading.setKind(record.getN().toString());
            reading.setRawValue(record.getV());
            reading.setRawUnit(record.getU() == null ? null : record.getU().toString());
            out.collect(reading);
        }
    }

    /** {@code timestamp * 1024 + deviceNumber}. */
    public static long uid(long timestamp, long deviceNumber) {
        return timestamp * 1024L + deviceNumber;
    }

    /** {@code zone * 8 + place} of a device name, or -1 when the name is not a water device name. */
    public static long deviceNumber(String deviceId) {
        Matcher flow = FLOW.matcher(deviceId);
        if (flow.matches()) {
            return Long.parseLong(flow.group(1)) * 8L;
        }
        Matcher pressure = PRESSURE.matcher(deviceId);
        if (pressure.matches()) {
            return Long.parseLong(pressure.group(1)) * 8L + Long.parseLong(pressure.group(2)) + 1L;
        }
        return -1L;
    }
}
