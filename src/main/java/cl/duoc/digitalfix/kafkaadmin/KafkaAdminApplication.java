package cl.duoc.digitalfix.kafkaadmin;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Administrador de la plataforma de streaming de DigitalFix (puerto 8088). */
@SpringBootApplication
public class KafkaAdminApplication {
    public static void main(String[] args) {
        SpringApplication.run(KafkaAdminApplication.class, args);
    }
}
