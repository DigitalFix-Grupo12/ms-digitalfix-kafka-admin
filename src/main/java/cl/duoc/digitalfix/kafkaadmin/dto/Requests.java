package cl.duoc.digitalfix.kafkaadmin.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Cuerpos de las operaciones de escritura (validados con Bean Validation). */
public final class Requests {

    private Requests() {}

    /**
     * Nuevo topico. Ej: {"name":"orders.analytics","partitions":3,"replicationFactor":3,
     * "configs":{"retention.ms":"604800000","cleanup.policy":"delete"}}
     */
    public record CreateTopicRequest(
            @NotBlank @Pattern(regexp = KafkaNames.TOPIC_REGEX, message = KafkaNames.TOPIC_MESSAGE) String name,
            @NotNull @Min(value = 1, message = "minimo 1 particion") @Max(value = 12, message = "maximo 12 particiones")
            Integer partitions,
            @NotNull @Min(value = 1, message = "minimo 1 replica") @Max(value = 3, message = "maximo 3 replicas (hay 3 brokers)")
            Integer replicationFactor,
            @Size(max = 10, message = "maximo 10 configuraciones") Map<String, String> configs) {}

    /**
     * Cambios de configuracion: {"set":{"retention.ms":"86400000"},"delete":["segment.ms"]}.
     * "delete" vuelve la clave a su valor por defecto del broker.
     */
    public record UpdateTopicConfigsRequest(
            @Size(max = 10) Map<String, String> set,
            @Size(max = 10) List<String> delete) {

        @JsonIgnore
        @AssertTrue(message = "indica al menos una configuracion en 'set' o en 'delete'")
        public boolean isNotEmpty() {
            return (set != null && !set.isEmpty()) || (delete != null && !delete.isEmpty());
        }
    }

    /** Kafka solo permite AUMENTAR particiones (nunca reducirlas). */
    public record IncreasePartitionsRequest(
            @NotNull @Min(value = 2, message = "el total debe ser al menos 2") @Max(value = 12, message = "maximo 12 particiones")
            Integer totalPartitions) {}

    public enum ResetStrategy { EARLIEST, LATEST, TIMESTAMP }

    /**
     * Mover los offsets de un consumer group (debe estar detenido: estado Empty).
     * EARLIEST = reprocesar todo lo retenido; LATEST = saltar el atraso; TIMESTAMP = desde una fecha.
     */
    public record ResetOffsetsRequest(
            @Pattern(regexp = KafkaNames.TOPIC_REGEX, message = KafkaNames.TOPIC_MESSAGE) String topic,
            @NotNull ResetStrategy strategy,
            Instant timestamp) {

        @JsonIgnore
        @AssertTrue(message = "TIMESTAMP requiere 'timestamp' (ISO-8601, ej. 2026-11-20T10:00:00Z)")
        public boolean isTimestampPresentWhenNeeded() {
            return strategy != ResetStrategy.TIMESTAMP || timestamp != null;
        }
    }
}
