package org.romanmoravskyi.phd.common.helpers;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.time.Duration;

public class EnvironmentHelper {

    public static ParameterTool loadConfig(StreamExecutionEnvironment env, String[] args) throws IOException {
        if (env instanceof LocalStreamEnvironment) {
            return ParameterTool.fromPropertiesFile("src/main/resources/config.properties");
        } else {
            return ParameterTool.fromArgs(args);
        }
    }

    public static void configureCheckpointing(StreamExecutionEnvironment executionEnvironment) {
        executionEnvironment.enableCheckpointing(10000, CheckpointingMode.EXACTLY_ONCE);
        executionEnvironment.getCheckpointConfig().setCheckpointTimeout(600000);
        executionEnvironment.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        executionEnvironment.getCheckpointConfig().enableUnalignedCheckpoints();
        executionEnvironment.getCheckpointConfig().setAlignedCheckpointTimeout(Duration.ZERO);
    }
}
