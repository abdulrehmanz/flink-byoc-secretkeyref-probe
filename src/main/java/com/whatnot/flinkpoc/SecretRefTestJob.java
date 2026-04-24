package com.whatnot.flinkpoc;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * SecretRefTestJob
 *
 * Purpose:
 *   Verify that Ververica BYOC honors the Apache Flink native configuration key
 *   `kubernetes.env.secretKeyRef` when it is set on the deployment's Flink
 *   configuration. On BYOC the key lands in the "Other Configuration" text box
 *   under the deployment's Configuration tab > Parameters section > Edit.
 *
 * How it works:
 *   1. In main(), read a fixed set of env var names and log a masked summary.
 *      This runs inside the JobManager pod. Appears in JM logs.
 *   2. Build a DataStream with a slow heartbeat source (one record per second)
 *      and a RichMapFunction. In open(), the map function reads the same env
 *      vars and logs the same masked summary. This runs inside the TaskManager
 *      pod. Appears in TM logs.
 *   3. The map function emits a compact status string per heartbeat so the
 *      Flink metrics / log viewer shows the job is alive.
 *   4. A PrintSinkFunction prints to TM stdout. Nothing is written to any
 *      external system.
 *
 * Safety:
 *   Secret values are never logged in full. Only length, a hash prefix, and
 *   the first and last three characters are logged. Enough to verify the
 *   plumbing worked without leaking the actual credential into logs.
 *
 * Env vars this job inspects by default:
 *   KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD, SR_API_KEY
 *
 * Override via program args:
 *   --envs KAFKA_SASL_PASSWORD,OTHER_VAR,YET_ANOTHER
 */
public final class SecretRefTestJob {

    private static final Logger LOG = LoggerFactory.getLogger(SecretRefTestJob.class);

    private static final List<String> DEFAULT_ENV_NAMES = Arrays.asList(
            "KAFKA_SASL_USERNAME",
            "KAFKA_SASL_PASSWORD",
            "SR_API_KEY"
    );

    public static void main(String[] args) throws Exception {
        List<String> envNames = parseEnvNames(args);

        // --- JM-side check ---
        LOG.info("[SecretRefTestJob] Starting. Inspecting envs in JobManager main(): {}", envNames);
        String jmReport = reportEnv("JM main", envNames);
        LOG.info(jmReport);
        // Also stdout so operators without log-aggregation can grep the JM console.
        System.out.println(jmReport);

        // --- Build a tiny streaming graph that stays alive ---
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> heartbeat = env.addSource(new HeartbeatSource())
                .name("heartbeat-source")
                .uid("heartbeat-source");

        DataStream<String> withReport = heartbeat
                .map(new EnvReportMapper(envNames))
                .name("env-report-mapper")
                .uid("env-report-mapper");

        withReport.print().name("stdout-sink").uid("stdout-sink");

        env.execute("secret-ref-test");
    }

    private static List<String> parseEnvNames(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            if ("--envs".equals(args[i])) {
                String[] parts = args[i + 1].split(",");
                return Arrays.asList(parts);
            }
        }
        return DEFAULT_ENV_NAMES;
    }

    /**
     * Build a safe, single-line report of which env vars are present, their
     * length, and their head/tail characters. Intentionally never prints the
     * full value.
     */
    static String reportEnv(String where, List<String> envNames) {
        Map<String, String> summary = new LinkedHashMap<>();
        for (String name : envNames) {
            String raw = System.getenv(name);
            summary.put(name, mask(raw));
        }
        StringBuilder sb = new StringBuilder();
        sb.append("[SecretRefTestJob] ENV CHECK (").append(where).append("):");
        boolean first = true;
        for (Map.Entry<String, String> e : summary.entrySet()) {
            sb.append(first ? " " : " | ");
            sb.append(e.getKey()).append(" ").append(e.getValue());
            first = false;
        }
        return sb.toString();
    }

    /**
     * Mask utility. Returns a summary of the value without leaking it.
     */
    static String mask(String raw) {
        if (raw == null) {
            return "MISSING";
        }
        int len = raw.length();
        if (len == 0) {
            return "EMPTY";
        }
        String head = raw.substring(0, Math.min(3, len));
        String tail = raw.substring(Math.max(0, len - 3));
        // Use absolute hashCode as a weak but deterministic fingerprint so
        // two pods with the same value produce the same fingerprint. Good
        // enough to cross-check that JM and TM saw the same secret value.
        int fp = Math.abs(raw.hashCode());
        return String.format("len=%d head=%s tail=%s fp=%d", len, head, tail, fp);
    }

    /**
     * Emits one heartbeat string per second. Keeps the TaskManager pod alive
     * so logs can be inspected for as long as the operator needs.
     */
    private static final class HeartbeatSource implements SourceFunction<String> {
        private volatile boolean running = true;

        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            long tick = 0;
            while (running) {
                ctx.collect("tick-" + tick);
                tick++;
                Thread.sleep(1000);
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    /**
     * Reads the env vars on operator open() (runs inside a TaskManager pod),
     * then prepends the report to every record so the sink prints it.
     */
    static final class EnvReportMapper extends RichMapFunction<String, String> {
        private static final Logger MAP_LOG = LoggerFactory.getLogger(EnvReportMapper.class);

        private final List<String> envNames;
        private transient String tmReport;
        private transient boolean reportedOnce;

        EnvReportMapper(List<String> envNames) {
            this.envNames = envNames;
        }

        @Override
        public void open(Configuration parameters) {
            // NOTE: open(Configuration) is the pre-1.19 API. It is still
            // supported on Flink 1.20 and keeps this job compatible with
            // BYOC clusters that are pinned to 1.17 or 1.18.
            tmReport = reportEnv("TM open", envNames);
            MAP_LOG.info(tmReport);
            System.out.println(tmReport);
            reportedOnce = true;
        }

        @Override
        public String map(String heartbeat) {
            // Log the TM report again on the first record so it lands in the
            // data stream's log context as well. Cheap, one-time.
            if (reportedOnce) {
                MAP_LOG.info("{} (first record after open)", tmReport);
                reportedOnce = false;
            }
            return heartbeat + " | " + tmReport;
        }
    }

    // Prevent instantiation.
    private SecretRefTestJob() {
    }
}
