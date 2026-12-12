package org.romanmoravskyi.phd.usecases.water.ingest;

import org.apache.flink.api.java.utils.ParameterTool;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;
import org.testng.annotations.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class DeviceRecordDeserializerTest {

    private static final String JSON = "{\"deviceId\":\"P-017-5\",\"typeId\":\"PT-NET\",\"districtId\":\"02\","
            + "\"zoneId\":\"017\",\"sectionId\":\"017-2\",\"serialNumber\":\"SN-1\",\"installDate\":\"2019-03-04\","
            + "\"calibrationOffset\":0.02,\"version\":41,\"validFrom\":1796256000000,\"active\":true,\"extra\":1,"
            + "\"measurements\":[{\"kind\":\"pressure\",\"rawUnit\":\"Pa\",\"unit\":\"bar\",\"factor\":0.00001,"
            + "\"min\":0,\"max\":16}]}";

    @Test
    public void readsTheContractMessage() throws Exception {
        DeviceRecord r = new DeviceRecordDeserializer().deserialize(JSON.getBytes(StandardCharsets.UTF_8));
        assertEquals(r.getDeviceId(), "P-017-5");
        assertEquals(r.getZoneId(), "017");
        assertEquals(r.getSectionId(), "017-2");
        assertEquals(r.getCalibrationOffset(), 0.02);
        assertEquals(r.getVersion(), 41);
        assertEquals(r.getValidFrom(), 1_796_256_000_000L);
        assertTrue(r.isActive());
        assertEquals(r.getMeasurements().size(), 1);
        assertEquals(r.measurement("pressure").getRawUnit(), "Pa");
        assertEquals(r.measurement("pressure").getFactor(), 0.00001);
        assertEquals(r.measurement("pressure").getMax(), 16.0);
        assertNull(r.measurement("flow"));
    }

    @Test
    public void invalidMessageIsSkipped() throws Exception {
        assertNull(new DeviceRecordDeserializer().deserialize("not json".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    public void registrySourceBuildsFromTheJobKeys() {
        ParameterTool params = ParameterTool.fromMap(Map.of(
                "source.bootstrap.servers", "localhost:9092",
                "source.topic", "input.senml-readings",
                "source.group", "g",
                "source.registry.topic", "input.device-registry",
                "source.registry.group", "water-registry"));
        assertNotNull(WaterSources.registry(params));
        assertNotNull(WaterSources.readings(params));
    }
}
