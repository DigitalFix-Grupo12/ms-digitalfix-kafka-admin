package cl.duoc.digitalfix.kafkaadmin.dto;

/** Reglas de nombres de Kafka (topicos y consumer groups). */
public final class KafkaNames {

    /** Kafka acepta letras, digitos, '.', '_' y '-' (max 249); no permite "." ni "..". */
    public static final String TOPIC_REGEX = "^(?!\\.{1,2}$)[a-zA-Z0-9._-]{1,249}$";
    public static final String TOPIC_MESSAGE = "nombre invalido: solo letras, digitos, '.', '_' y '-' (1 a 249 caracteres)";

    public static final String GROUP_REGEX = "^[a-zA-Z0-9._-]{1,200}$";
    public static final String GROUP_MESSAGE = "consumer group invalido: solo letras, digitos, '.', '_' y '-'";

    private KafkaNames() {}
}
