package org.romanmoravskyi.phd.usecases.water.rule;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One open alert per zone and cause (stage 10 of the use case). A confirmed cause with no open alert opens one; a
 * confirmed cause with an open alert is a repeat and is only counted. An open cause clears after
 * {@code cleanWindows} windows in a row without its own condition.
 */
public final class RepeatSuppressor implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String OPENED = "OPENED";
    public static final String REPEAT = "REPEAT";
    public static final String CLEARED = "CLEARED";

    private final int cleanWindows;

    public RepeatSuppressor(int cleanWindows) {
        this.cleanWindows = cleanWindows;
    }

    /** An open alert. */
    @Getter
    @Setter
    public static class Open implements Serializable {

        private static final long serialVersionUID = 1L;

        /** The end of the window that opened it. */
        private long openSince;
        private int repeatCount;
        /** Windows in a row without the condition of the cause. */
        private int windowsWithout;

        public Open() {
        }
    }

    /** The open alerts of a zone, by cause. */
    @Getter
    @Setter
    public static class State implements Serializable {

        private static final long serialVersionUID = 1L;

        private Map<String, Open> open = new LinkedHashMap<>();

        public State() {
        }
    }

    /** What happened to one cause in one window ({@code suppression[]} of contract 7.2). */
    @Getter
    public static final class Decision implements Serializable {

        private static final long serialVersionUID = 1L;

        private final String cause;
        private final String decision;
        private final long openSince;
        private final int repeatCount;

        Decision(String cause, String decision, Open open) {
            this.cause = cause;
            this.decision = decision;
            this.openSince = open.getOpenSince();
            this.repeatCount = open.getRepeatCount();
        }

        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("cause", cause);
            m.put("decision", decision);
            m.put("openSince", openSince);
            m.put("repeatCount", repeatCount);
            return m;
        }
    }

    /** Applies the causes and conditions of one window; the confirmed causes first, then the cleared ones. */
    public List<Decision> apply(State state, List<String> causes, List<String> conditionsMet, long windowEnd) {
        List<Decision> decisions = new ArrayList<>();
        for (String cause : causes) {
            Open open = state.getOpen().get(cause);
            if (open == null) {
                open = new Open();
                open.setOpenSince(windowEnd);
                state.getOpen().put(cause, open);
                decisions.add(new Decision(cause, OPENED, open));
            } else {
                open.setRepeatCount(open.getRepeatCount() + 1);
                open.setWindowsWithout(0);
                decisions.add(new Decision(cause, REPEAT, open));
            }
        }
        for (Iterator<Map.Entry<String, Open>> it = state.getOpen().entrySet().iterator(); it.hasNext(); ) {
            Map.Entry<String, Open> e = it.next();
            if (causes.contains(e.getKey())) {
                continue;
            }
            Open open = e.getValue();
            if (conditionsMet.contains(e.getKey())) {
                open.setWindowsWithout(0);
            } else {
                open.setWindowsWithout(open.getWindowsWithout() + 1);
                if (open.getWindowsWithout() >= cleanWindows) {
                    decisions.add(new Decision(e.getKey(), CLEARED, open));
                    it.remove();
                }
            }
        }
        return decisions;
    }
}
