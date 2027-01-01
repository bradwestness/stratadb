package io.stratadb.connect;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

/**
 * Kafka Connect {@link SinkConnector} writing Kafka topics into a StrataDB keyspace via atomic,
 * idempotent {@code Batch}/{@code Put}/{@code Delete} RPCs.
 */
public final class StrataSinkConnector extends SinkConnector {
    private Map<String, String> rawConfig = Map.of();

    @Override
    public String version() {
        return StrataConnectorConfig.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        new StrataConnectorConfig(StrataConnectorConfig.sinkConfigDef(), props);
        this.rawConfig = new LinkedHashMap<>(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return StrataSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        int count = Math.max(1, maxTasks);
        List<Map<String, String>> configs = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            configs.add(new LinkedHashMap<>(rawConfig));
        }
        return configs;
    }

    @Override
    public void stop() {
        this.rawConfig = Map.of();
    }

    @Override
    public ConfigDef config() {
        return StrataConnectorConfig.sinkConfigDef();
    }
}
