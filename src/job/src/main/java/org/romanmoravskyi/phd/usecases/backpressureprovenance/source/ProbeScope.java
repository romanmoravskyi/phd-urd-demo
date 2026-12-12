package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

/**
 * Which vertices the backpressure probe reads.
 *
 * <p>Backpressure at a vertex <i>V</i> detects a bottleneck strictly <b>downstream</b> of <i>V</i>; it is
 * structurally blind to <i>V itself</i> being the bottleneck (a saturated vertex reports busy&asymp;1000 /
 * backpressured&asymp;0, and the backpressure surfaces on its <i>upstream</i> neighbour instead). Probing one
 * fixed vertex therefore has a blind spot: if DETAILED-level lineage stamping ever saturates the
 * broadcast-process vertex itself, the signal appears on the Kafka source task and a single-vertex probe misses
 * it entirely.
 *
 * <p>{@link #NON_TERMINAL} closes that blind spot by taking {@code max(saturation)} over <b>every</b> vertex
 * that has a downstream consumer (the source chain and the broadcast-process vertex) so whichever of them the
 * bottleneck sits behind, some probed vertex sees it. It stays entirely inside the "native backpressure signal"
 * claim: the same signal, probed everywhere it is defined.
 *
 * <p>Terminal vertices are excluded because backpressure is measured on a task's <i>output</i> network buffers
 * and a terminal task has none: the window+sinks vertex reads exactly {@code 0.000} at every sample regardless
 * of load (verified on the cluster). Including it could only drag
 * the {@code max()} down or waste a REST call.
 */
public enum ProbeScope {

    /** Probe the single vertex named by {@code control.target.operator.name} (the original single-vertex behaviour). */
    SINGLE,

    /** Probe every non-terminal vertex and take the maximum saturation. The default. */
    NON_TERMINAL;

    /** Parses the {@code control.probe.scope} config value; accepts {@code single} / {@code non-terminal}. */
    public static ProbeScope parse(String value) {
        if (value == null) {
            return NON_TERMINAL;
        }
        String normalized = value.trim().toLowerCase().replace("_", "-");
        return switch (normalized) {
            case "single", "single-vertex" -> SINGLE;
            case "non-terminal", "nonterminal", "all-non-terminal" -> NON_TERMINAL;
            default -> throw new IllegalArgumentException(
                    "control.probe.scope must be 'single' or 'non-terminal', got: " + value);
        };
    }
}
