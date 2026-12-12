package org.romanmoravskyi.phd.usecases.water.job;

import org.apache.flink.api.java.utils.ParameterTool;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.source.ProvenanceControlSource;
import org.romanmoravskyi.phd.usecases.backpressureprovenance.source.BackpressureControlSource;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.ScheduledControlSource;
import org.testng.annotations.Test;

import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/** demo: new test for the control.source.type selection; moved here with the selection from the removed storage job. */
public class ControlSourceSelectionTest {

    private static ParameterTool params(String type) {
        return ParameterTool.fromMap(Map.of(
                "control.source.type", type,
                "control.schedule", "0s:DETAILED"));
    }

    @Test
    public void backpressureSelectsTheFrozenController() {
        assertTrue(WaterNetworkJob.selectControlSource(params("backpressure"))
                instanceof BackpressureControlSource);
    }

    @Test
    public void scheduledAndCpuStayAvailable() {
        assertTrue(WaterNetworkJob.selectControlSource(params("scheduled"))
                instanceof ScheduledControlSource);
        assertTrue(WaterNetworkJob.selectControlSource(params("cpu"))
                instanceof ProvenanceControlSource);
    }

    @Test
    public void unknownTypeFailsFast() {
        assertThrows(IllegalArgumentException.class,
                () -> WaterNetworkJob.selectControlSource(params("busy")));
    }

    @Test
    public void backpressureTargetIsThisJobsPreShuffleVertex() {
        ParameterTool adjusted = WaterNetworkJob.withStorageBackpressureTarget(
                ParameterTool.fromMap(Map.of("control.target.operator.name", "sensor-reading-provenance-process-function")));
        assertEquals(adjusted.get("control.target.operator.name"), "storage-provenance-control-function");

        ParameterTool overridden = WaterNetworkJob.withStorageBackpressureTarget(
                ParameterTool.fromMap(Map.of("storage.control.target.operator.name", "custom-vertex")));
        assertEquals(overridden.get("control.target.operator.name"), "custom-vertex");
    }
}
