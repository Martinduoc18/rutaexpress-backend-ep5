package cl.duoc.rutaexpress.bff.dto;

import java.util.List;
import java.util.Map;

/** Tópico de Kafka tal como lo describe ms-rutaexpress-kafkaadmin. */
public record KafkaTopicDTO(
        String name,
        int partitions,
        int replicationFactor,
        Map<String, String> configs,
        List<PartitionDTO> partitionDetails) {

    public record PartitionDTO(int partition, int leader, List<Integer> replicas, List<Integer> inSyncReplicas) {
    }
}
