package cl.duoc.rutaexpress.bff.dto;

import java.time.Instant;

/** Línea del registro de actividad de analytics (eventos Kafka y mensajes fallidos). */
public record AnalyticsEventDTO(
        long sequence,
        Instant receivedAt,
        String source,
        String eventType,
        String reference,
        String detail,
        String topic,
        int partition,
        long offset) {
}
