package cl.duoc.digitalfix.kafkaadmin.controller;

import cl.duoc.digitalfix.kafkaadmin.dto.Views.ClusterView;
import cl.duoc.digitalfix.kafkaadmin.service.KafkaAdminService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** GET /api/kafka/cluster: id del cluster, controlador y brokers vivos. */
@RestController
@RequestMapping("/api/kafka/cluster")
public class ClusterController {

    private final KafkaAdminService service;

    public ClusterController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping
    public ClusterView cluster() {
        return service.cluster();
    }
}
