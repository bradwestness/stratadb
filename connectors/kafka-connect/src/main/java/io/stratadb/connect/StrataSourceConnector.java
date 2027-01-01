package io.stratadb.connect;

import io.stratadb.client.StrataClient;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.util.ConnectorUtils;

/**
 * Kafka Connect {@link SourceConnector} streaming StrataDB snapshots and live change-feed events
 * across all keyspace partitions discovered via {@code StrataAdmin/GetRouting}.
 */
public final class StrataSourceConnector extends SourceConnector {
    private Map<String, String> rawConfig = Map.of();
    private List<String> discoveredPartitions = List.of();

    @Override
    public String version() {
        return StrataConnectorConfig.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        this.rawConfig = new LinkedHashMap<>(props);
        StrataConnectorConfig cfg =
                new StrataConnectorConfig(StrataConnectorConfig.sourceConfigDef(), props);
        List<String> explicit = cfg.assignedPartitions();
        if (!explicit.isEmpty()) {
            this.discoveredPartitions = new ArrayList<>(explicit);
            Collections.sort(this.discoveredPartitions);
            return;
        }
        try (StrataClient client = StrataConnectUtil.newClient(cfg)) {
            this.discoveredPartitions = discoverPartitions(client);
        }
    }

    static List<String> discoverPartitions(StrataClient client) {
        StrataClient.CallResult res = client.getRouting();
        List<String> active = new ArrayList<>();
        Object rawParts = res.value().get("partitions");
        if (rawParts instanceof List<?> parts) {
            for (Object item : parts) {
                if (!(item instanceof Map<?, ?> m)) {
                    continue;
                }
                if (Boolean.TRUE.equals(m.get("sealed"))) {
                    continue;
                }
                String pid = StrataConnectUtil.asString(m.get("partition_id"));
                if (!pid.isEmpty() && !active.contains(pid)) {
                    active.add(pid);
                }
            }
        }
        if (active.isEmpty()) {
            active.add("p0");
        }
        Collections.sort(active);
        return active;
    }

    @Override
    public Class<? extends Task> taskClass() {
        return StrataSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<String> parts = discoveredPartitions.isEmpty() ? List.of("p0") : discoveredPartitions;
        int taskCount = Math.max(1, Math.min(maxTasks, parts.size()));
        List<List<String>> groups = ConnectorUtils.groupPartitions(parts, taskCount);
        List<Map<String, String>> configs = new ArrayList<>(groups.size());
        for (List<String> group : groups) {
            Map<String, String> taskCfg = new LinkedHashMap<>(rawConfig);
            taskCfg.put(StrataConnectorConfig.ASSIGNED_PARTITIONS_CONFIG, String.join(",", group));
            configs.add(taskCfg);
        }
        return configs;
    }

    @Override
    public void stop() {
        this.discoveredPartitions = List.of();
    }

    @Override
    public ConfigDef config() {
        return StrataConnectorConfig.sourceConfigDef();
    }
}
