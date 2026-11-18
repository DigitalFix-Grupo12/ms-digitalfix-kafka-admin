package cl.duoc.digitalfix.kafkaadmin.controller;

import cl.duoc.digitalfix.kafkaadmin.dto.KafkaNames;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.CreateTopicRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.IncreasePartitionsRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.UpdateTopicConfigsRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.TopicDetail;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.TopicSummary;
import cl.duoc.digitalfix.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.util.List;

/**
 * Topicos.
 * <pre>
 * GET    /api/kafka/topics?includeInternal=false   lista (particiones, RF, mensajes, sub-replicadas)
 * GET    /api/kafka/topics/{name}                   detalle: lider/replicas/ISR/offsets por particion + configs
 * POST   /api/kafka/topics                          crea (201 + Location)
 * PATCH  /api/kafka/topics/{name}/configs           cambia configs {"set":{..},"delete":[..]}
 * POST   /api/kafka/topics/{name}/partitions        aumenta particiones {"totalPartitions":n}
 * DELETE /api/kafka/topics/{name}                   elimina (204); topicos del sistema -> 409
 * </pre>
 */
@RestController
@RequestMapping("/api/kafka/topics")
public class TopicController {

    private final KafkaAdminService service;

    public TopicController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping
    public List<TopicSummary> list(@RequestParam(defaultValue = "false") boolean includeInternal) {
        return service.listTopics(includeInternal);
    }

    @GetMapping("/{name}")
    public TopicDetail get(@PathVariable @Pattern(regexp = KafkaNames.TOPIC_REGEX, message = KafkaNames.TOPIC_MESSAGE) String name) {
        return service.describeTopic(name);
    }

    @PostMapping
    public ResponseEntity<TopicDetail> create(@Valid @RequestBody CreateTopicRequest request,
                                              @RequestHeader(value = AdminHeaders.USER, defaultValue = AdminHeaders.UNKNOWN) String user) {
        TopicDetail created = service.createTopic(request, user);
        return ResponseEntity.created(ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{name}").buildAndExpand(created.name()).toUri()).body(created);
    }

    @PatchMapping("/{name}/configs")
    public TopicDetail updateConfigs(
            @PathVariable @Pattern(regexp = KafkaNames.TOPIC_REGEX, message = KafkaNames.TOPIC_MESSAGE) String name,
            @Valid @RequestBody UpdateTopicConfigsRequest request,
            @RequestHeader(value = AdminHeaders.USER, defaultValue = AdminHeaders.UNKNOWN) String user) {
        return service.updateConfigs(name, request, user);
    }

    @PostMapping("/{name}/partitions")
    public TopicDetail increasePartitions(
            @PathVariable @Pattern(regexp = KafkaNames.TOPIC_REGEX, message = KafkaNames.TOPIC_MESSAGE) String name,
            @Valid @RequestBody IncreasePartitionsRequest request,
            @RequestHeader(value = AdminHeaders.USER, defaultValue = AdminHeaders.UNKNOWN) String user) {
        return service.increasePartitions(name, request, user);
    }

    @DeleteMapping("/{name}")
    public ResponseEntity<Void> delete(
            @PathVariable @Pattern(regexp = KafkaNames.TOPIC_REGEX, message = KafkaNames.TOPIC_MESSAGE) String name,
            @RequestHeader(value = AdminHeaders.USER, defaultValue = AdminHeaders.UNKNOWN) String user) {
        service.deleteTopic(name, user);
        return ResponseEntity.noContent().build();
    }
}
