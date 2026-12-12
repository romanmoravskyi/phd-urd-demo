package org.romanmoravskyi.phd;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.romanmoravskyi.phd.common.helpers.EnvironmentHelper;
// demo: the water network job, the only job.
import org.romanmoravskyi.phd.usecases.water.job.WaterNetworkJob;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Entry point. Ported from the {@code JobRunner} of the aging-study code (see NOTICE), trimmed to the one job this
 * repo runs.
 *
 * <p>demo: that repo's runner dispatched five job types of the author's earlier studies; none is kept. The only
 * job here is the water network job ({@code job.type=water-network}, also the default), and the switch still
 * fails fast on anything else.
 */
public class JobRunner {
    private static final Logger logger = LoggerFactory.getLogger(JobRunner.class);

    private static final DateTimeFormatter RUN_ID_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment executionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment();
        final ParameterTool parameters = EnvironmentHelper.loadConfig(executionEnvironment, args);

        EnvironmentHelper.configureCheckpointing(executionEnvironment);

        if (executionEnvironment instanceof LocalStreamEnvironment) {
            executionEnvironment.setParallelism(8);
        }

        final String runId = parameters.get("run.id", RUN_ID_FMT.format(Instant.now()));

        // demo: job.type is optional; the water network job is the default and the only accepted value.
        final String jobType = parameters.get("job.type", "water-network");
        final String jobName = String.format("URD-%s-%s", jobType, runId);

        final Job job = getJob(jobType, jobName);

        job.run(executionEnvironment, parameters);
    }

    private static Job getJob(String jobType, String jobName) {
        logger.info("Job type: {}, job name: {}", jobType, jobName);

        return switch (jobType) {
            // demo: the water network job is the only job.
            case "water-network" -> new WaterNetworkJob(jobName);
            default -> throw new IllegalArgumentException(
                    "Unknown job type: " + jobType + ". This repo runs only 'water-network'."); // demo: message reworded
        };
    }
}
