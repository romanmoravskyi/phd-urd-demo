package org.romanmoravskyi.phd.usecases.water.rule;

import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class RepeatSuppressorTest {

    private static final String DROP = AnomalyRule.PRESSURE_DROP;
    private static final String DEV = AnomalyRule.SENSOR_DEVIATION;

    private final RepeatSuppressor suppressor = new RepeatSuppressor(3);

    private static List<String> decisions(List<RepeatSuppressor.Decision> list) {
        List<String> out = new ArrayList<>();
        for (RepeatSuppressor.Decision d : list) {
            out.add(d.getCause() + ":" + d.getDecision());
        }
        return out;
    }

    @Test
    public void oneAlertPerCauseAndRepeatsAreCounted() {
        RepeatSuppressor.State state = new RepeatSuppressor.State();
        assertEquals(decisions(suppressor.apply(state, List.of(DROP), List.of(DROP, DEV), 60_000)),
                List.of(DROP + ":OPENED"));
        assertEquals(decisions(suppressor.apply(state, List.of(DROP, DEV), List.of(DROP, DEV), 120_000)),
                List.of(DROP + ":REPEAT", DEV + ":OPENED"));
        List<RepeatSuppressor.Decision> third = suppressor.apply(state, List.of(DROP, DEV), List.of(DROP, DEV), 180_000);
        assertEquals(decisions(third), List.of(DROP + ":REPEAT", DEV + ":REPEAT"));
        assertEquals(third.get(0).getRepeatCount(), 2);
        assertEquals(third.get(0).getOpenSince(), 60_000L);
        assertEquals(third.get(1).getRepeatCount(), 1);
        assertEquals(third.get(1).getOpenSince(), 120_000L);
        assertEquals(third.get(0).toMap().keySet(), java.util.Set.of("cause", "decision", "openSince", "repeatCount"));
    }

    @Test
    public void aCauseClearsAfterCleanWindowsWithoutItsCondition() {
        RepeatSuppressor.State state = new RepeatSuppressor.State();
        suppressor.apply(state, List.of(DEV), List.of(DEV), 60_000);
        assertTrue(suppressor.apply(state, List.of(), List.of(), 120_000).isEmpty());
        assertTrue(suppressor.apply(state, List.of(), List.of(), 180_000).isEmpty());
        // The condition without its confirmation keeps the alert open and restarts the count.
        assertTrue(suppressor.apply(state, List.of(), List.of(DEV), 240_000).isEmpty());
        assertTrue(suppressor.apply(state, List.of(), List.of(), 300_000).isEmpty());
        assertTrue(suppressor.apply(state, List.of(), List.of(), 360_000).isEmpty());
        assertEquals(decisions(suppressor.apply(state, List.of(), List.of(), 420_000)), List.of(DEV + ":CLEARED"));
        assertTrue(state.getOpen().isEmpty());
        assertEquals(decisions(suppressor.apply(state, List.of(DEV), List.of(DEV), 480_000)), List.of(DEV + ":OPENED"));
    }

    @Test
    public void anotherConditionDoesNotHoldAnOpenCause() {
        RepeatSuppressor.State state = new RepeatSuppressor.State();
        suppressor.apply(state, List.of(DROP), List.of(DROP), 60_000);
        suppressor.apply(state, List.of(), List.of(DEV), 120_000);
        suppressor.apply(state, List.of(), List.of(DEV), 180_000);
        assertEquals(decisions(suppressor.apply(state, List.of(), List.of(DEV), 240_000)), List.of(DROP + ":CLEARED"));
    }
}
