package cl.duoc.digitalfix.kafkaadmin.service;

import cl.duoc.digitalfix.kafkaadmin.config.KafkaAdminProperties;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.CreateTopicRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.IncreasePartitionsRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.ResetOffsetsRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.UpdateTopicConfigsRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.BrokerView;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.ClusterView;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.ConfigView;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.GroupDetail;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.GroupSummary;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.MemberView;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.OffsetView;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.PartitionReset;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.PartitionView;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.ResetResult;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.TopicDetail;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.TopicSummary;
import cl.duoc.digitalfix.kafkaadmin.exception.AdminExceptions;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Logica del administrador de Kafka sobre AdminClient. Los controladores no
 * conocen Kafka: llaman a este servicio y reciben DTO.
 *
 * <ul>
 *   <li>Topicos: listar, describir (lideres, ISR, offsets, configs), crear, eliminar,
 *       cambiar configuraciones (lista blanca) y aumentar particiones.</li>
 *   <li>Consumer groups: listar con lag, describir (miembros, asignaciones, offsets y lag
 *       por particion), mover offsets (EARLIEST/LATEST/TIMESTAMP) y eliminar.</li>
 *   <li>Topicos del sistema protegidos: no se eliminan ni se reparticionan desde la API.</li>
 * </ul>
 * Cada operacion de escritura queda en el log con el usuario (X-User-Name) que la pidio.
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    /** Configs que se muestran siempre en el detalle aunque tengan el valor por defecto. */
    private static final Set<String> KEY_CONFIGS = Set.of("retention.ms", "retention.bytes", "cleanup.policy",
            "min.insync.replicas", "segment.bytes", "min.compaction.lag.ms");
    private static final Set<String> CLEANUP_POLICIES = Set.of("delete", "compact", "compact,delete", "delete,compact");
    private static final Set<String> COMPRESSION = Set.of("producer", "uncompressed", "gzip", "snappy", "lz4", "zstd");

    private final AdminClient admin;
    private final KafkaAdminProperties props;

    public KafkaAdminService(AdminClient admin, KafkaAdminProperties props) {
        this.admin = admin;
        this.props = props;
    }

    // ------------------------------------------------------------------ cluster

    public ClusterView cluster() {
        var result = admin.describeCluster();
        String clusterId = get(result.clusterId());
        Node controller = get(result.controller());
        int controllerId = controller == null ? -1 : controller.id();
        List<BrokerView> nodes = get(result.nodes()).stream()
                .sorted(Comparator.comparingInt(Node::id))
                .map(n -> new BrokerView(n.id(), n.host(), n.port(), n.rack(), n.id() == controllerId))
                .toList();
        return new ClusterView(clusterId, controllerId, nodes.size(), nodes);
    }

    // ------------------------------------------------------------------ topicos

    public List<TopicSummary> listTopics(boolean includeInternal) {
        Set<String> names = get(admin.listTopics(new ListTopicsOptions().listInternal(includeInternal)).listings())
                .stream().map(TopicListing::name).collect(Collectors.toSet());
        if (names.isEmpty()) return List.of();
        Map<String, TopicDescription> descriptions = get(admin.describeTopics(names).allTopicNames());

        List<TopicPartition> all = descriptions.values().stream()
                .flatMap(d -> d.partitions().stream().map(p -> new TopicPartition(d.name(), p.partition())))
                .toList();
        Map<TopicPartition, Long> begin = offsets(all, OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(all, OffsetSpec.latest());

        return descriptions.values().stream()
                .sorted(Comparator.comparing(TopicDescription::name))
                .map(d -> {
                    long messages = d.partitions().stream().mapToLong(p -> {
                        TopicPartition tp = new TopicPartition(d.name(), p.partition());
                        return Math.max(0, end.getOrDefault(tp, 0L) - begin.getOrDefault(tp, 0L));
                    }).sum();
                    int underReplicated = (int) d.partitions().stream()
                            .filter(p -> p.isr().size() < p.replicas().size()).count();
                    return new TopicSummary(d.name(), d.partitions().size(), replicationFactor(d), d.isInternal(),
                            props.isProtected(d.name()), underReplicated, messages);
                })
                .toList();
    }

    public TopicDetail describeTopic(String name) {
        return describeTopic(name, null);
    }

    private TopicDetail describeTopic(String name, String note) {
        TopicDescription d = get(admin.describeTopics(List.of(name)).allTopicNames()).get(name);
        List<TopicPartition> tps = d.partitions().stream().map(p -> new TopicPartition(name, p.partition())).toList();
        Map<TopicPartition, Long> begin = offsets(tps, OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(tps, OffsetSpec.latest());

        List<PartitionView> partitions = d.partitions().stream()
                .sorted(Comparator.comparingInt(TopicPartitionInfo::partition))
                .map(p -> {
                    TopicPartition tp = new TopicPartition(name, p.partition());
                    long b = begin.getOrDefault(tp, 0L);
                    long e = end.getOrDefault(tp, 0L);
                    return new PartitionView(p.partition(), p.leader() == null ? -1 : p.leader().id(),
                            ids(p.replicas()), ids(p.isr()), b, e, Math.max(0, e - b));
                })
                .toList();

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        Config config = get(admin.describeConfigs(List.of(resource)).all()).get(resource);
        List<ConfigView> configs = config.entries().stream()
                .filter(c -> !c.isDefault() || KEY_CONFIGS.contains(c.name()))
                .sorted(Comparator.comparing(ConfigEntry::name))
                .map(c -> new ConfigView(c.name(), c.value(), c.source().name(), c.isDefault()))
                .toList();

        return new TopicDetail(name, partitions.size(), replicationFactor(d), props.isProtected(name),
                partitions, configs, note);
    }

    public TopicDetail createTopic(CreateTopicRequest req, String user) {
        if (req.partitions() > props.maxPartitions()) {
            throw new AdminExceptions.InvalidRequest("maximo " + props.maxPartitions() + " particiones");
        }
        int brokers = get(admin.describeCluster().nodes()).size();
        if (req.replicationFactor() > brokers) {
            throw new AdminExceptions.InvalidRequest("replicationFactor %d mayor que los brokers disponibles (%d)"
                    .formatted(req.replicationFactor(), brokers));
        }
        Map<String, String> configs = req.configs() == null ? Map.of() : req.configs();
        validateConfigs(configs, req.replicationFactor());

        NewTopic topic = new NewTopic(req.name(), req.partitions(), req.replicationFactor().shortValue()).configs(configs);
        get(admin.createTopics(List.of(topic)).all());
        log.info("[ADMIN] {} creo el topico {} ({} particiones, RF {}, configs {})", user, req.name(),
                req.partitions(), req.replicationFactor(), configs);
        return retryDescribe(req.name(), "Topico creado");
    }

    public void deleteTopic(String name, String user) {
        assertNotProtected(name, "eliminar");
        get(admin.deleteTopics(List.of(name)).all());
        log.info("[ADMIN] {} elimino el topico {}", user, name);
    }

    public TopicDetail updateConfigs(String name, UpdateTopicConfigsRequest req, String user) {
        TopicDetail current = describeTopic(name); // 404 si no existe
        Map<String, String> set = req.set() == null ? Map.of() : req.set();
        List<String> delete = req.delete() == null ? List.of() : req.delete();
        validateConfigs(set, current.replicationFactor());
        delete.forEach(this::assertAllowedKey);

        List<AlterConfigOp> ops = new ArrayList<>();
        set.forEach((k, v) -> ops.add(new AlterConfigOp(new ConfigEntry(k, v), AlterConfigOp.OpType.SET)));
        delete.forEach(k -> ops.add(new AlterConfigOp(new ConfigEntry(k, ""), AlterConfigOp.OpType.DELETE)));

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        get(admin.incrementalAlterConfigs(Map.of(resource, ops)).all());
        log.info("[ADMIN] {} cambio configs de {}: set={} delete={}", user, name, set, delete);
        return describeTopic(name, "Configuracion actualizada");
    }

    public TopicDetail increasePartitions(String name, IncreasePartitionsRequest req, String user) {
        assertNotProtected(name, "cambiar las particiones de");
        TopicDetail current = describeTopic(name);
        int total = req.totalPartitions();
        if (total <= current.partitions()) {
            throw new AdminExceptions.InvalidRequest("Kafka solo permite aumentar particiones: el topico tiene %d"
                    .formatted(current.partitions()));
        }
        if (total > props.maxPartitions()) {
            throw new AdminExceptions.InvalidRequest("maximo " + props.maxPartitions() + " particiones");
        }
        get(admin.createPartitions(Map.of(name, NewPartitions.increaseTo(total))).all());
        log.info("[ADMIN] {} aumento las particiones de {}: {} -> {}", user, name, current.partitions(), total);
        return retryDescribe(name, "Particiones aumentadas de %d a %d. Ojo: las claves nuevas pueden caer en otra particion."
                .formatted(current.partitions(), total), total);
    }

    // ------------------------------------------------------------------ consumer groups

    public List<GroupSummary> listGroups() {
        List<String> ids = get(admin.listConsumerGroups().all()).stream()
                .map(l -> l.groupId()).sorted().toList();
        if (ids.isEmpty()) return List.of();
        Map<String, ConsumerGroupDescription> descriptions = get(admin.describeConsumerGroups(ids).all());

        List<GroupSummary> out = new ArrayList<>();
        for (String id : ids) {
            ConsumerGroupDescription d = descriptions.get(id);
            Map<TopicPartition, OffsetAndMetadata> committed = committedOffsets(id);
            Map<TopicPartition, Long> end = offsets(committed.keySet(), OffsetSpec.latest());
            long lag = committed.entrySet().stream()
                    .mapToLong(e -> Math.max(0, end.getOrDefault(e.getKey(), 0L) - e.getValue().offset())).sum();
            List<String> topics = new ArrayList<>(committed.keySet().stream().map(TopicPartition::topic)
                    .collect(Collectors.toCollection(TreeSet::new)));
            out.add(new GroupSummary(id, d.state().name(), d.members().size(),
                    d.coordinator() == null ? -1 : d.coordinator().id(), topics, lag));
        }
        return out;
    }

    public GroupDetail describeGroup(String groupId) {
        ConsumerGroupDescription d = get(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
        Map<TopicPartition, OffsetAndMetadata> committed = committedOffsets(groupId);
        if (d.state() == ConsumerGroupState.DEAD && d.members().isEmpty() && committed.isEmpty()) {
            throw new AdminExceptions.NotFound("El consumer group '" + groupId + "' no existe");
        }

        Map<TopicPartition, String> owner = new HashMap<>();
        List<MemberView> members = new ArrayList<>();
        for (MemberDescription m : d.members()) {
            List<String> assigned = m.assignment().topicPartitions().stream()
                    .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                    .map(tp -> tp.topic() + "-" + tp.partition())
                    .toList();
            m.assignment().topicPartitions().forEach(tp -> owner.put(tp, m.clientId()));
            members.add(new MemberView(m.consumerId(), m.clientId(), m.host(), assigned));
        }

        Set<TopicPartition> tps = new HashSet<>(committed.keySet());
        tps.addAll(owner.keySet());
        Map<TopicPartition, Long> end = offsets(tps, OffsetSpec.latest());
        List<OffsetView> offsets = tps.stream()
                .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .map(tp -> {
                    OffsetAndMetadata c = committed.get(tp);
                    long committedOffset = c == null ? -1 : c.offset();
                    long endOffset = end.getOrDefault(tp, 0L);
                    long lag = committedOffset < 0 ? endOffset : Math.max(0, endOffset - committedOffset);
                    return new OffsetView(tp.topic(), tp.partition(), committedOffset, endOffset, lag,
                            owner.getOrDefault(tp, ""));
                })
                .toList();
        long totalLag = offsets.stream().mapToLong(OffsetView::lag).sum();

        return new GroupDetail(groupId, d.state().name(), d.partitionAssignor(),
                d.coordinator() == null ? -1 : d.coordinator().id(), members, offsets, totalLag);
    }

    public ResetResult resetOffsets(String groupId, ResetOffsetsRequest req, String user) {
        ConsumerGroupDescription d = get(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
        if (d.state() != ConsumerGroupState.EMPTY && d.state() != ConsumerGroupState.DEAD) {
            throw new AdminExceptions.Conflict("El grupo esta " + d.state().name()
                    + " con " + d.members().size() + " consumidor(es): detenlos antes de mover offsets");
        }
        Map<TopicPartition, OffsetAndMetadata> committed = committedOffsets(groupId);
        Set<TopicPartition> targets = committed.keySet().stream()
                .filter(tp -> req.topic() == null || tp.topic().equals(req.topic()))
                .collect(Collectors.toSet());
        if (targets.isEmpty() && req.topic() != null) {
            TopicDescription td = get(admin.describeTopics(List.of(req.topic())).allTopicNames()).get(req.topic());
            td.partitions().forEach(p -> targets.add(new TopicPartition(req.topic(), p.partition())));
        }
        if (targets.isEmpty()) {
            throw new AdminExceptions.InvalidRequest("El grupo no tiene offsets confirmados: indica 'topic'");
        }

        OffsetSpec spec = switch (req.strategy()) {
            case EARLIEST -> OffsetSpec.earliest();
            case LATEST -> OffsetSpec.latest();
            case TIMESTAMP -> OffsetSpec.forTimestamp(req.timestamp().toEpochMilli());
        };
        Map<TopicPartition, Long> target = offsets(targets, spec);
        Map<TopicPartition, Long> latest = offsets(targets, OffsetSpec.latest());

        Map<TopicPartition, OffsetAndMetadata> newOffsets = new LinkedHashMap<>();
        List<PartitionReset> changes = new ArrayList<>();
        targets.stream()
                .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .forEach(tp -> {
                    long after = target.getOrDefault(tp, -1L);
                    if (after < 0) after = latest.getOrDefault(tp, 0L); // timestamp sin mensajes posteriores
                    newOffsets.put(tp, new OffsetAndMetadata(after));
                    OffsetAndMetadata before = committed.get(tp);
                    changes.add(new PartitionReset(tp.topic(), tp.partition(), before == null ? -1 : before.offset(), after));
                });
        get(admin.alterConsumerGroupOffsets(groupId, newOffsets).all());
        log.info("[ADMIN] {} movio los offsets de {} ({}{}): {}", user, groupId, req.strategy(),
                req.timestamp() == null ? "" : " " + req.timestamp(), changes);
        return new ResetResult(groupId, req.strategy().name(), changes);
    }

    public void deleteGroup(String groupId, String user) {
        get(admin.deleteConsumerGroups(List.of(groupId)).all());
        log.info("[ADMIN] {} elimino el consumer group {}", user, groupId);
    }

    // ------------------------------------------------------------------ apoyo

    private void validateConfigs(Map<String, String> configs, int replicationFactor) {
        configs.forEach((key, value) -> {
            assertAllowedKey(key);
            if (value == null || value.isBlank()) {
                throw new AdminExceptions.InvalidRequest("'" + key + "' no puede estar vacio");
            }
            String v = value.trim();
            switch (key) {
                case "cleanup.policy" -> {
                    if (!CLEANUP_POLICIES.contains(v.replace(" ", ""))) {
                        throw new AdminExceptions.InvalidRequest("cleanup.policy acepta: delete, compact o compact,delete");
                    }
                }
                case "compression.type" -> {
                    if (!COMPRESSION.contains(v)) {
                        throw new AdminExceptions.InvalidRequest("compression.type acepta: " + COMPRESSION);
                    }
                }
                case "min.insync.replicas" -> {
                    long n = number(key, v);
                    if (n < 1 || n > replicationFactor) {
                        throw new AdminExceptions.InvalidRequest("min.insync.replicas debe estar entre 1 y el replicationFactor ("
                                + replicationFactor + ")");
                    }
                }
                case "retention.ms", "retention.bytes" -> {
                    if (number(key, v) < -1) {
                        throw new AdminExceptions.InvalidRequest(key + " debe ser >= -1 (-1 = sin limite)");
                    }
                }
                default -> {
                    if (number(key, v) < 0) {
                        throw new AdminExceptions.InvalidRequest(key + " debe ser >= 0");
                    }
                }
            }
        });
    }

    private void assertAllowedKey(String key) {
        if (!props.allowedConfigs().contains(key)) {
            throw new AdminExceptions.InvalidRequest("configuracion no permitida: '" + key + "' (permitidas: "
                    + String.join(", ", props.allowedConfigs()) + ")");
        }
    }

    private static long number(String key, String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException ex) {
            throw new AdminExceptions.InvalidRequest(key + " debe ser numerico");
        }
    }

    private void assertNotProtected(String topic, String action) {
        if (props.isProtected(topic)) {
            throw new AdminExceptions.Conflict("'" + topic + "' es un topico del sistema: no se puede " + action
                    + " desde la API (si se pueden ajustar sus configuraciones)");
        }
    }

    /** Tras crear o ampliar, la metadata tarda unos ms en propagarse a todos los brokers. */
    private TopicDetail retryDescribe(String name, String note) {
        return retryDescribe(name, note, 0);
    }

    /**
     * Los metadatos del broker que responde se actualizan de forma asincrona:
     * justo despues de crear un topico o aumentar sus particiones puede
     * devolver la vista anterior. Se reintenta hasta ver el cambio aplicado.
     */
    private TopicDetail retryDescribe(String name, String note, int minPartitions) {
        RuntimeException last = null;
        for (int i = 0; i < 25; i++) {
            try {
                TopicDetail detail = describeTopic(name, note);
                if (detail.partitions() >= minPartitions
                        && detail.partitionDetails().stream().allMatch(p -> p.leader() >= 0)) return detail;
            } catch (AdminExceptions.NotFound ex) {
                last = ex;
            }
            sleep(200);
        }
        if (last != null) throw last;
        return describeTopic(name, note);
    }

    private Map<TopicPartition, OffsetAndMetadata> committedOffsets(String groupId) {
        Map<TopicPartition, OffsetAndMetadata> raw = get(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());
        Map<TopicPartition, OffsetAndMetadata> out = new HashMap<>();
        raw.forEach((tp, om) -> { if (om != null) out.put(tp, om); });
        return out;
    }

    private Map<TopicPartition, Long> offsets(Collection<TopicPartition> tps, OffsetSpec spec) {
        if (tps.isEmpty()) return Map.of();
        Map<TopicPartition, OffsetSpec> request = tps.stream().collect(Collectors.toMap(Function.identity(), tp -> spec));
        return get(admin.listOffsets(request).all()).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    private static int replicationFactor(TopicDescription d) {
        return d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
    }

    private static List<Integer> ids(List<Node> nodes) {
        return nodes.stream().map(Node::id).sorted().toList();
    }

    private <T> T get(KafkaFuture<T> future) {
        try {
            return future.get(props.operationTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException ex) {
            throw AdminExceptions.translate(ex.getCause());
        } catch (TimeoutException ex) {
            throw new AdminExceptions.KafkaUnavailable("El cluster Kafka no respondio a tiempo", ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AdminExceptions.KafkaUnavailable("Operacion interrumpida", ex);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
