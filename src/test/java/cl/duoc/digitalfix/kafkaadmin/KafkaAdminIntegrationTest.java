package cl.duoc.digitalfix.kafkaadmin;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.Map;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * API completa contra un cluster Kafka embebido de 3 brokers (como el de docker-compose):
 * topicos con 3 particiones x 3 replicas, configs, particiones, consumer groups y lag.
 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@AutoConfigureMockMvc
@EmbeddedKafka(count = 3, partitions = 3, topics = "workorders.events")
class KafkaAdminIntegrationTest {

    @Autowired private MockMvc mvc;
    @Autowired private EmbeddedKafkaBroker broker;

    @Test
    void clusterMuestraLosTresBrokers() throws Exception {
        mvc.perform(get("/api/kafka/cluster"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.brokers").value(3))
                .andExpect(jsonPath("$.nodes", hasSize(3)));
    }

    @Test
    void cicloDeVidaDeUnTopico() throws Exception {
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON).header("X-User-Name", "admin@test")
                        .content("""
                                {"name":"analytics.orders","partitions":3,"replicationFactor":3,
                                 "configs":{"retention.ms":"3600000","cleanup.policy":"delete","min.insync.replicas":"2"}}
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", containsString("/api/kafka/topics/analytics.orders")))
                .andExpect(jsonPath("$.partitions").value(3))
                .andExpect(jsonPath("$.replicationFactor").value(3))
                .andExpect(jsonPath("$.partitionDetails[*].replicas", everyItem(hasSize(3))))
                .andExpect(jsonPath("$.configs[?(@.name=='retention.ms')].value", hasItem("3600000")));

        // Duplicado -> 409
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"analytics.orders\",\"partitions\":1,\"replicationFactor\":1}"))
                .andExpect(status().isConflict());

        // Modificar configuracion (retencion y politica de limpieza)
        mvc.perform(patch("/api/kafka/topics/analytics.orders/configs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"set\":{\"retention.ms\":\"7200000\",\"cleanup.policy\":\"compact,delete\"}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.configs[?(@.name=='retention.ms')].value", hasItem("7200000")))
                .andExpect(jsonPath("$.configs[?(@.name=='cleanup.policy')].value", hasItem("compact,delete")));

        // Aumentar particiones (y no permitir reducir)
        mvc.perform(post("/api/kafka/topics/analytics.orders/partitions").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"totalPartitions\":6}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.partitions").value(6));
        mvc.perform(post("/api/kafka/topics/analytics.orders/partitions").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"totalPartitions\":4}"))
                .andExpect(status().isBadRequest());

        // Listado
        mvc.perform(get("/api/kafka/topics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].name", hasItem("analytics.orders")));

        // Eliminar
        mvc.perform(delete("/api/kafka/topics/analytics.orders")).andExpect(status().isNoContent());
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                mvc.perform(get("/api/kafka/topics/analytics.orders")).andExpect(status().isNotFound()));
    }

    @Test
    void topicoDelSistemaNoSeEliminaNiReparticiona() throws Exception {
        mvc.perform(delete("/api/kafka/topics/workorders.events"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail", containsString("sistema")));
        mvc.perform(post("/api/kafka/topics/workorders.events/partitions").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"totalPartitions\":6}"))
                .andExpect(status().isConflict());
    }

    @Test
    void validacionesDevuelven400ConDetalle() throws Exception {
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"mal nombre!\",\"partitions\":0,\"replicationFactor\":9}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.name").exists())
                .andExpect(jsonPath("$.errors.partitions").exists())
                .andExpect(jsonPath("$.errors.replicationFactor").exists());

        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"t.valido\",\"partitions\":3,\"replicationFactor\":3,\"configs\":{\"foo.bar\":\"1\"}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail", containsString("no permitida")));

        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"t.valido\",\"partitions\":3,\"replicationFactor\":2,\"configs\":{\"min.insync.replicas\":\"3\"}}"))
                .andExpect(status().isBadRequest());

        mvc.perform(get("/api/kafka/topics/no.existe")).andExpect(status().isNotFound());
    }

    @Test
    void consumerGroupMuestraLagYPermiteMoverOffsets() throws Exception {
        String topic = "lag.demo";
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"" + topic + "\",\"partitions\":1,\"replicationFactor\":3}"))
                .andExpect(status().isCreated());

        try (Producer<String, String> producer = new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
                new StringSerializer(), new StringSerializer()).createProducer()) {
            for (int i = 0; i < 5; i++) producer.send(new ProducerRecord<>(topic, "k" + i, "v" + i));
            producer.flush();
        }
        // El grupo procesa 2 de 5 y se detiene -> lag 3
        Map<String, Object> config = KafkaTestUtils.consumerProps("grupo-demo", "false", broker);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(config,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(java.util.List.of(topic));
            KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(30), 5);
            consumer.commitSync(Map.of(new TopicPartition(topic, 0), new OffsetAndMetadata(2)));
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                mvc.perform(get("/api/kafka/consumer-groups/grupo-demo"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.state").value("EMPTY"))
                        .andExpect(jsonPath("$.totalLag").value(3))
                        .andExpect(jsonPath("$.offsets[0].committedOffset").value(2))
                        .andExpect(jsonPath("$.offsets[0].endOffset").value(5)));

        mvc.perform(get("/api/kafka/consumer-groups"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].groupId", hasItem("grupo-demo")));

        // Saltar el atraso
        mvc.perform(post("/api/kafka/consumer-groups/grupo-demo/reset-offsets").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"strategy\":\"LATEST\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.partitions[0].before").value(2))
                .andExpect(jsonPath("$.partitions[0].after").value(5));
        // Reprocesar todo lo retenido
        mvc.perform(post("/api/kafka/consumer-groups/grupo-demo/reset-offsets").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"strategy\":\"EARLIEST\",\"topic\":\"" + topic + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.partitions[0].after").value(0));
        // TIMESTAMP sin fecha -> 400
        mvc.perform(post("/api/kafka/consumer-groups/grupo-demo/reset-offsets").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"strategy\":\"TIMESTAMP\"}"))
                .andExpect(status().isBadRequest());

        mvc.perform(get("/api/kafka/consumer-groups/grupo-inexistente")).andExpect(status().isNotFound());
    }
}
