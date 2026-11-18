package cl.duoc.digitalfix.kafkaadmin.controller;

import cl.duoc.digitalfix.kafkaadmin.dto.KafkaNames;
import cl.duoc.digitalfix.kafkaadmin.dto.Requests.ResetOffsetsRequest;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.GroupDetail;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.GroupSummary;
import cl.duoc.digitalfix.kafkaadmin.dto.Views.ResetResult;
import cl.duoc.digitalfix.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Consumer groups.
 * <pre>
 * GET    /api/kafka/consumer-groups                         lista con estado, miembros y lag total
 * GET    /api/kafka/consumer-groups/{groupId}               miembros, asignacion de particiones, offsets y lag
 * POST   /api/kafka/consumer-groups/{groupId}/reset-offsets {"strategy":"EARLIEST|LATEST|TIMESTAMP","topic":..,"timestamp":..}
 * DELETE /api/kafka/consumer-groups/{groupId}               elimina un grupo sin consumidores (204)
 * </pre>
 */
@RestController
@RequestMapping("/api/kafka/consumer-groups")
public class ConsumerGroupController {

    private final KafkaAdminService service;

    public ConsumerGroupController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping
    public List<GroupSummary> list() {
        return service.listGroups();
    }

    @GetMapping("/{groupId}")
    public GroupDetail get(@PathVariable @Pattern(regexp = KafkaNames.GROUP_REGEX, message = KafkaNames.GROUP_MESSAGE) String groupId) {
        return service.describeGroup(groupId);
    }

    @PostMapping("/{groupId}/reset-offsets")
    public ResetResult reset(
            @PathVariable @Pattern(regexp = KafkaNames.GROUP_REGEX, message = KafkaNames.GROUP_MESSAGE) String groupId,
            @Valid @RequestBody ResetOffsetsRequest request,
            @RequestHeader(value = AdminHeaders.USER, defaultValue = AdminHeaders.UNKNOWN) String user) {
        return service.resetOffsets(groupId, request, user);
    }

    @DeleteMapping("/{groupId}")
    public ResponseEntity<Void> delete(
            @PathVariable @Pattern(regexp = KafkaNames.GROUP_REGEX, message = KafkaNames.GROUP_MESSAGE) String groupId,
            @RequestHeader(value = AdminHeaders.USER, defaultValue = AdminHeaders.UNKNOWN) String user) {
        service.deleteGroup(groupId, user);
        return ResponseEntity.noContent().build();
    }
}
