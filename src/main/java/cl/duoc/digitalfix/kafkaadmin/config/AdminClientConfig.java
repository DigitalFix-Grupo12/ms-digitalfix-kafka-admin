package cl.duoc.digitalfix.kafkaadmin.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * AdminClient compartido, construido con la configuracion de {@code spring.kafka.*}
 * (bootstrap servers con los 3 brokers: si uno cae, el cliente usa los otros).
 * Se cierra al detener la aplicacion.
 */
@Configuration
@EnableConfigurationProperties(KafkaAdminProperties.class)
public class AdminClientConfig {

    @Bean(destroyMethod = "close")
    public AdminClient kafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
