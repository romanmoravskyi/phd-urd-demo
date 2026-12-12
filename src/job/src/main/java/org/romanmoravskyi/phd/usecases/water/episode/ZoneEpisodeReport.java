package org.romanmoravskyi.phd.usecases.water.episode;

import java.io.Serializable;
import java.util.HashMap;

/**
 * Report of one router subtask at one release of the drain signal (contract 4): the detailed documents it
 * emitted per episode key since its state started. A key that is missing counts 0. A count in a report whose
 * {@code signal} is at or above the change that ended the episode is final.
 *
 * <p>Flink POJO (public no-arg constructor, public fields).
 */
public class ZoneEpisodeReport implements Serializable {

    private static final long serialVersionUID = 1L;

    public int subtask;
    public int numSubtasks;
    /** The released drain signal: a {@code changeSeq}. */
    public long signal;
    /** End of the window at which the release ran (epoch ms). */
    public long windowEnd;
    public long emittedAt;
    /** Detailed documents per {@code episodeKey}. */
    public HashMap<String, Long> counts = new HashMap<>();

    public ZoneEpisodeReport() {
    }

    public ZoneEpisodeReport(int subtask, int numSubtasks, long signal, long windowEnd, long emittedAt,
                             HashMap<String, Long> counts) {
        this.subtask = subtask;
        this.numSubtasks = numSubtasks;
        this.signal = signal;
        this.windowEnd = windowEnd;
        this.emittedAt = emittedAt;
        this.counts = counts;
    }

    /** The count of an episode key; a missing key is 0. */
    public long count(String episodeKey) {
        Long c = counts == null ? null : counts.get(episodeKey);
        return c == null ? 0L : c;
    }

    @Override
    public String toString() {
        return "ZoneEpisodeReport{subtask=" + subtask + "/" + numSubtasks + ", signal=" + signal
                + ", windowEnd=" + windowEnd + ", counts=" + counts + "}";
    }
}
