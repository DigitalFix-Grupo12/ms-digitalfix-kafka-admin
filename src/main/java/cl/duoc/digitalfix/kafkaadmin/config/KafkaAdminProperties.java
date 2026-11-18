package cl.duoc.digitalfix.kafkaadmin.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;

/** Reglas del administrador ({@code digitalfix.kafka-admin.*}): limites y topicos protegidos. */
@Validated
@ConfigurationProperties(prefix = "digitalfix.kafka-admin")
public record KafkaAdminProperties(
        @NotNull Duration operationTimeout,
        List<String> protectedTopics,
        List<String> protectedSuffixes,
        @Min(1) @Max(100) int maxPartitions,
        @Min(1) @Max(5) int maxReplicationFactor,
        List<String> allowedConfigs) {

    public KafkaAdminProperties {
        protectedTopics = trim(protectedTopics);
        protectedSuffixes = trim(protectedSuffixes);
        allowedConfigs = trim(allowedConfigs);
    }

    /** Topicos del sistema, sus DLT y los internos de Kafka (__consumer_offsets, ...). */
    public boolean isProtected(String topic) {
        return topic.startsWith("__") || protectedTopics.contains(topic)
                || protectedSuffixes.stream().anyMatch(topic::endsWith);
    }

    private static List<String> trim(List<String> values) {
        return values == null ? List.of()
                : values.stream().map(String::trim).filter(s -> !s.isEmpty()).toList();
    }
}
