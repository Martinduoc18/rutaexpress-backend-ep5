package cl.duoc.rutaexpress.bff.controller;

import cl.duoc.rutaexpress.bff.dto.KafkaConsumerGroupDTO;
import cl.duoc.rutaexpress.bff.dto.KafkaTopicDTO;
import cl.duoc.rutaexpress.bff.service.KafkaAdminClientService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Solo lectura: el frontend consulta el estado de Kafka; la administración se hace con kafkaadmin. */
@RestController
@RequestMapping("/api/v1/bff/kafka")
public class BffKafkaController {

    private final KafkaAdminClientService kafkaAdminClientService;

    public BffKafkaController(KafkaAdminClientService kafkaAdminClientService) {
        this.kafkaAdminClientService = kafkaAdminClientService;
    }

    @GetMapping("/topics")
    public ResponseEntity<List<KafkaTopicDTO>> getTopics() {
        return ResponseEntity.ok(kafkaAdminClientService.getTopics());
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<List<KafkaConsumerGroupDTO>> getConsumerGroups() {
        return ResponseEntity.ok(kafkaAdminClientService.getConsumerGroups());
    }
}
