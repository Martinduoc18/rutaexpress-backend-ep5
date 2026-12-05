package cl.duoc.rutaexpress.ms_rutaexpress_analytics.dto;

import java.time.Instant;

/**
 * Una línea del registro de actividad. source: SHIPMENT, CATALOG o DLT (mensaje que falló y fue a una Dead Letter Topic).
 */
public record LoggedEventDTO(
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
