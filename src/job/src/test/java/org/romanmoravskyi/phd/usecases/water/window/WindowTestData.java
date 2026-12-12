package org.romanmoravskyi.phd.usecases.water.window;

import org.romanmoravskyi.phd.usecases.water.level.WaterLevel;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

/** Builds stamped readings for the window tests. */
final class WindowTestData {

    private WindowTestData() {
    }

    static WaterReading reading(String deviceId, String kind, double value, WaterLevel level, long changeSeq) {
        WaterReading r = new WaterReading();
        r.setUid(deviceId.hashCode());
        r.setDeviceId(deviceId);
        r.setKind(kind);
        r.setUnit("pressure".equals(kind) ? "bar" : "m3/h");
        r.setTypeId("pressure".equals(kind) ? "PT-NET" : "FM-IN");
        r.setZoneId("017");
        r.setDistrictId("02");
        r.setSectionId("017-1");
        r.setSerialNumber("SN-" + deviceId);
        r.setRegistryVersion(41);
        r.setRegistryValidFrom(1_000L);
        r.setValue(value);
        r.setFlag(WaterReading.FLAG_OK);
        r.setLevel(level);
        r.setEpisodeKey("z017-0003");
        r.setEpisodeSeq(3);
        r.setIncidentId("inc-z017-0001");
        r.setChangeSeq(changeSeq);
        return r;
    }

    static WaterReading unusable(WaterReading r) {
        r.setFlag(WaterReading.FLAG_UNUSABLE);
        r.setExcludedReason(WaterReading.EXCLUDED_RANGE);
        return r;
    }

    static String pressureId(int n) {
        return "P-017-" + n;
    }
}
