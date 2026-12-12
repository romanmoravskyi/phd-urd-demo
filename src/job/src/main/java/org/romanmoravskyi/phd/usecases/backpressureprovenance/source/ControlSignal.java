package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

/**
 * Which scraped quantity the controller thresholds on.
 *
 * <p>{@link #BACKPRESSURE} is the backpressure controller's actual control signal and the default. {@link #BUSY} exists
 * <b>only</b> to run the falsifying ablation arm of the sink-throttle experiment:
 * it is a deliberately weaker
 * controller that we expect to <b>fail</b>, and it is never the shipped configuration.
 *
 * <p>Why the ablation is worth running. Flink does not measure busy time directly: it derives it as
 * {@code busyTime = 1000 − idleTime − backPressuredTime}. Under a downstream stall the monitored upstream
 * vertex blocks on output buffers, so {@code backPressuredTime → ~1000} and {@code busyTime → low}: a
 * busy-led controller reads the vertex as <b>cool</b> at the exact moment it must read <b>hot</b>. The two
 * signals are anti-correlated by construction in this scenario, and the ablation makes that visible as data
 * instead of an assertion.
 *
 * <p><b>Do not strawman this in the write-up.</b> A properly built FLIP-271-style busy-led controller does not
 * watch one fixed vertex: it takes the <i>bottleneck's</i> load, and that variant <i>would</i> catch a slow
 * sink, because blocking sink I/O surfaces as high busy time on the terminal task ({@code busyTime} is a
 * residual, so I/O wait masquerades as work there). The defensible claim is narrower: busy time <b>at a fixed
 * upstream observation point</b> cannot detect the stall, and busy time <b>anywhere</b> requires bottleneck
 * identification plus per-deployment threshold calibration: whereas backpressure is a single, cause-agnostic
 * probe. Run this arm with {@code control.probe.scope=single} so it is exactly that fixed-observation-point
 * controller and nothing more is claimed.
 */
public enum ControlSignal {

    /** The backpressure ratio. The backpressure controller's control signal. */
    BACKPRESSURE,

    /** The busy ratio. Ablation only: expected to fail under a slow sink. */
    BUSY;

    /** Parses the {@code control.signal} config value. */
    public static ControlSignal parse(String value) {
        if (value == null) {
            return BACKPRESSURE;
        }
        return switch (value.trim().toLowerCase()) {
            case "backpressure", "bp" -> BACKPRESSURE;
            case "busy", "busytime" -> BUSY;
            default -> throw new IllegalArgumentException(
                    "control.signal must be 'backpressure' or 'busy', got: " + value);
        };
    }
}
