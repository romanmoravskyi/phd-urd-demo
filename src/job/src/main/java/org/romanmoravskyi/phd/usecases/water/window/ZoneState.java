package org.romanmoravskyi.phd.usecases.water.window;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.usecases.water.rule.AnomalyRule;
import org.romanmoravskyi.phd.usecases.water.rule.RepeatSuppressor;

import java.io.Serializable;

/**
 * State of one zone across windows, kept in the global state of the keyed window function: the window count and
 * what the rule keeps (baseline ring, cause counters, clean-window counter, frozen flag) and the open alerts.
 */
@Getter
@Setter
public class ZoneState implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Windows of the zone seen since the job was submitted. */
    private int windowCount;
    private long lastWindowEnd;
    private AnomalyRule.State rule = new AnomalyRule.State();
    private RepeatSuppressor.State alerts = new RepeatSuppressor.State();

    public ZoneState() {
    }
}
