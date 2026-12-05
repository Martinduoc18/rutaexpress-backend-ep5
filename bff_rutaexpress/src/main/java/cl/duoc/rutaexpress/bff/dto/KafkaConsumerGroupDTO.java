package cl.duoc.rutaexpress.bff.dto;

import java.util.List;

/** Consumer group tal como lo describe ms-rutaexpress-kafkaadmin (incluye el lag por partición). */
public record KafkaConsumerGroupDTO(
        String groupId,
        String state,
        String partitionAssignor,
        int memberCount,
        long totalLag,
        List<MemberDTO> members,
        List<PartitionLagDTO> partitions) {

    public record MemberDTO(String memberId, String clientId, String host, List<String> assignedPartitions) {
    }

    public record PartitionLagDTO(String topic, int partition, long committedOffset, long endOffset, long lag) {
    }
}
