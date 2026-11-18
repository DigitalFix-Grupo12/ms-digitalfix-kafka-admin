package cl.duoc.digitalfix.kafkaadmin.exception;

import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

/** Errores de negocio del administrador y su traduccion desde las excepciones de Kafka. */
public final class AdminExceptions {

    private AdminExceptions() {}

    /** 400: la solicitud viola una regla (config no permitida, reducir particiones...). */
    public static class InvalidRequest extends RuntimeException {
        public InvalidRequest(String message) { super(message); }
    }

    /** 404 */
    public static class NotFound extends RuntimeException {
        public NotFound(String message) { super(message); }
    }

    /** 409: conflicto con el estado actual (ya existe, topico protegido, grupo activo...). */
    public static class Conflict extends RuntimeException {
        public Conflict(String message) { super(message); }
    }

    /** 503: el cluster no respondio a tiempo. */
    public static class KafkaUnavailable extends RuntimeException {
        public KafkaUnavailable(String message, Throwable cause) { super(message, cause); }
    }

    /** 502: Kafka rechazo la operacion por otro motivo. */
    public static class KafkaOperationFailed extends RuntimeException {
        public KafkaOperationFailed(String message, Throwable cause) { super(message, cause); }
    }

    public static RuntimeException translate(Throwable cause) {
        if (cause instanceof TopicExistsException) return new Conflict(cause.getMessage());
        if (cause instanceof UnknownTopicOrPartitionException) return new NotFound("El topico no existe");
        if (cause instanceof GroupIdNotFoundException) return new NotFound("El consumer group no existe");
        if (cause instanceof GroupNotEmptyException) {
            return new Conflict("El consumer group tiene consumidores activos: detenlos antes de esta operacion");
        }
        if (cause instanceof InvalidReplicationFactorException || cause instanceof InvalidPartitionsException
                || cause instanceof InvalidConfigurationException || cause instanceof InvalidTopicException
                || cause instanceof PolicyViolationException
                || cause instanceof org.apache.kafka.common.errors.InvalidRequestException) {
            return new InvalidRequest(cause.getMessage());
        }
        if (cause instanceof org.apache.kafka.common.errors.TimeoutException) {
            return new KafkaUnavailable("El cluster Kafka no respondio a tiempo", cause);
        }
        if (cause instanceof RuntimeException re && re.getClass().getPackageName().startsWith("cl.duoc")) {
            return re;
        }
        return new KafkaOperationFailed(cause == null ? "Error desconocido de Kafka" : cause.getMessage(), cause);
    }
}
