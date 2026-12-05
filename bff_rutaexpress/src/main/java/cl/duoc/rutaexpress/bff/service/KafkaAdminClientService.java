package cl.duoc.rutaexpress.bff.service;

import cl.duoc.rutaexpress.bff.dto.KafkaConsumerGroupDTO;
import cl.duoc.rutaexpress.bff.dto.KafkaTopicDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Consulta a ms-rutaexpress-kafkaadmin: tópicos declarados y consumer groups, reenviando el JWT. */
@Service
public class KafkaAdminClientService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminClientService.class);

    private final RestClient restClient;

    public KafkaAdminClientService(@Qualifier("kafkaAdminRestClient") RestClient restClient) {
        this.restClient = restClient;
    }

    /** Todos los tópicos con su detalle (particiones, réplicas, configuración). */
    public List<KafkaTopicDTO> getTopics() {
        List<String> names = restClient.get()
                .uri("/api/v1/kafka/topics")
                .retrieve()
                .body(new ParameterizedTypeReference<List<String>>() {});
        List<KafkaTopicDTO> topics = new ArrayList<>();
        if (names == null) {
            return topics;
        }
        for (String name : names) {
            try {
                KafkaTopicDTO topic = restClient.get()
                        .uri("/api/v1/kafka/topics/{name}", name)
                        .retrieve()
                        .body(KafkaTopicDTO.class);
                if (topic != null) {
                    topics.add(topic);
                }
            } catch (RestClientException ex) {
                // un tópico que desaparece entre el listado y el detalle no debe romper la pantalla
                log.warn("No se pudo describir el tópico {}: {}", name, ex.getMessage());
            }
        }
        return topics;
    }

    /** Todos los consumer groups con miembros y lag. */
    public List<KafkaConsumerGroupDTO> getConsumerGroups() {
        List<Map<String, Object>> summaries = restClient.get()
                .uri("/api/v1/kafka/consumer-groups")
                .retrieve()
                .body(new ParameterizedTypeReference<List<Map<String, Object>>>() {});
        List<KafkaConsumerGroupDTO> groups = new ArrayList<>();
        if (summaries == null) {
            return groups;
        }
        for (Map<String, Object> summary : summaries) {
            Object groupId = summary.get("groupId");
            if (groupId == null) {
                continue;
            }
            try {
                KafkaConsumerGroupDTO group = restClient.get()
                        .uri("/api/v1/kafka/consumer-groups/{id}", groupId.toString())
                        .retrieve()
                        .body(KafkaConsumerGroupDTO.class);
                if (group != null) {
                    groups.add(group);
                }
            } catch (RestClientException ex) {
                log.warn("No se pudo describir el consumer group {}: {}", groupId, ex.getMessage());
            }
        }
        return groups;
    }
}
