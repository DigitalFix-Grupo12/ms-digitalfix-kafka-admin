package cl.duoc.digitalfix.kafkaadmin.dto;

import java.util.List;

/** Respuestas de la API (solo lectura). */
public final class Views {

    private Views() {}

    public record BrokerView(int id, String host, int port, String rack, boolean controller) {}

    public record ClusterView(String clusterId, int controllerId, int brokers, List<BrokerView> nodes) {}

    /** underReplicatedPartitions > 0 = alguna particion con menos replicas en sincronia que las definidas. */
    public record TopicSummary(String name, int partitions, int replicationFactor, boolean internal,
                               boolean protectedTopic, int underReplicatedPartitions, long messages) {}

    public record PartitionView(int partition, int leader, List<Integer> replicas, List<Integer> isr,
                                long beginningOffset, long endOffset, long messages) {}

    public record ConfigView(String name, String value, String source, boolean isDefault) {}

    public record TopicDetail(String name, int partitions, int replicationFactor, boolean protectedTopic,
                              List<PartitionView> partitionDetails, List<ConfigView> configs, String note) {}

    public record GroupSummary(String groupId, String state, int members, int coordinator,
                               List<String> topics, long totalLag) {}

    public record MemberView(String memberId, String clientId, String host, List<String> assignments) {}

    /** lag = endOffset - committedOffset: mensajes que el grupo aun no procesa en esa particion. */
    public record OffsetView(String topic, int partition, long committedOffset, long endOffset, long lag,
                             String consumer) {}

    public record GroupDetail(String groupId, String state, String assignor, int coordinator,
                              List<MemberView> members, List<OffsetView> offsets, long totalLag) {}

    public record PartitionReset(String topic, int partition, long before, long after) {}

    public record ResetResult(String groupId, String strategy, List<PartitionReset> partitions) {}
}
