package org.romanmoravskyi.phd.usecases.water.level;

import org.apache.flink.api.java.utils.ParameterTool;

import java.io.Serializable;

/** The level.* keys of the job: the detailed-zone limit and the two topic names. */
public class ZoneLevelSettings implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String KEY_WATCH_TOPIC = "level.watch.topic";
    public static final String KEY_CHANGE_TOPIC = "level.change.topic";
    public static final String KEY_MAX_DETAILED = "level.zones.maxDetailed";

    public static final String DEFAULT_WATCH_TOPIC = "control.zone-watch";
    public static final String DEFAULT_CHANGE_TOPIC = "output.zone-level";
    public static final int DEFAULT_MAX_DETAILED = 5;
    public static final int MIN_MAX_DETAILED = 1;
    public static final int MAX_MAX_DETAILED = 60;

    private final int maxDetailed;
    private final String watchTopic;
    private final String changeTopic;

    public ZoneLevelSettings(int maxDetailed, String watchTopic, String changeTopic) {
        if (maxDetailed < MIN_MAX_DETAILED || maxDetailed > MAX_MAX_DETAILED) {
            throw new IllegalArgumentException(KEY_MAX_DETAILED + " must be in " + MIN_MAX_DETAILED + ".."
                    + MAX_MAX_DETAILED + ": " + maxDetailed);
        }
        this.maxDetailed = maxDetailed;
        this.watchTopic = requireTopic(KEY_WATCH_TOPIC, watchTopic);
        this.changeTopic = requireTopic(KEY_CHANGE_TOPIC, changeTopic);
    }

    public static ZoneLevelSettings fromParams(ParameterTool params) {
        return new ZoneLevelSettings(
                params.getInt(KEY_MAX_DETAILED, DEFAULT_MAX_DETAILED),
                params.get(KEY_WATCH_TOPIC, DEFAULT_WATCH_TOPIC),
                params.get(KEY_CHANGE_TOPIC, DEFAULT_CHANGE_TOPIC));
    }

    private static String requireTopic(String key, String value) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(key + " must not be empty");
        }
        return value.trim();
    }

    public int getMaxDetailed() {
        return maxDetailed;
    }

    public String getWatchTopic() {
        return watchTopic;
    }

    public String getChangeTopic() {
        return changeTopic;
    }
}
