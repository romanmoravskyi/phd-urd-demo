package org.romanmoravskyi.phd.usecases.water.job;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.http.HttpHost;
import org.junit.jupiter.api.Test;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.usecases.water.model.WaterReading;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class WaterSinksTest {

    private static WaterReading reading() {
        WaterReading r = new WaterReading();
        r.setDeviceId("P-017-0");
        r.setZoneId("z017");
        r.setKind("PRESSURE");
        r.setTimestamp(1_700_000_000_000L);
        r.setValue(3.41);
        r.setFlag(WaterReading.FLAG_OK);
        r.setRegistryVersion(2);
        r.setReceivedAt(1_700_000_000_250L);
        r.setRawValue(341000);
        return r;
    }

    @Test
    void documentHasExactlyTheFieldsOfContract76() {
        Map<String, Object> document = WaterSinks.archiveDocument(reading());
        assertEquals(List.of("deviceId", "zoneId", "kind", "timestamp", "value", "flag", "registryVersion", "receivedAt"),
                List.copyOf(document.keySet()));
        assertEquals("P-017-0", document.get("deviceId"));
        assertEquals("z017", document.get("zoneId"));
        assertEquals("PRESSURE", document.get("kind"));
        assertEquals(1_700_000_000_000L, document.get("timestamp"));
        assertEquals(3.41, document.get("value"));
        assertEquals("OK", document.get("flag"));
        assertEquals(2, document.get("registryVersion"));
        assertEquals(1_700_000_000_250L, document.get("receivedAt"));
    }

    @Test
    void idIsAutomatic() {
        IndexRequest request = WaterSinks.archiveRequest("readings-archive", reading());
        assertEquals("readings-archive", request.index());
        assertNull(request.id());
    }

    @Test
    void hostAndPortAreTheSharedToxiproxyKeys() {
        ParameterTool params = ParameterTool.fromMap(Map.of(
                "sink.opensearch.hostname", "demo-toxiproxy",
                "sink.opensearch.port", "9201",
                "sink.opensearch.aggregated-readings.hostname", "demo-opensearch",
                "sink.opensearch.aggregated-readings.port", "9200"));
        HttpHost host = WaterSinks.archiveHost(params);
        assertEquals("demo-toxiproxy", host.getHostName());
        assertEquals(9201, host.getPort());
    }

    @Test
    void demoPropertiesGiveTheArchiveItsOwnBatchKeys() throws IOException {
        ParameterTool params;
        try (InputStream in = WaterSinksTest.class.getResourceAsStream("/demo.properties")) {
            assertNotNull(in);
            params = ParameterTool.fromPropertiesFile(in);
        }
        assertEquals("readings-archive", params.get("sink.opensearch.archive.index"));
        assertEquals(1000, params.getInt("sink.opensearch.archive.batch.size"));
        assertEquals(500, params.getInt("sink.opensearch.archive.batch.interval.milliseconds"));
        assertEquals("demo-toxiproxy", params.get("sink.opensearch.hostname"));
        assertEquals(9201, params.getInt("sink.opensearch.port"));
        assertEquals(100, params.getInt("sink.opensearch.batch.size"));
    }

    @Test
    void sinkBuilds() {
        ParameterTool params = ParameterTool.fromMap(Map.of(
                "sink.opensearch.hostname", "demo-toxiproxy",
                "sink.opensearch.port", "9201"));
        assertNotNull(WaterSinks.archiveSink(params));
    }
}
