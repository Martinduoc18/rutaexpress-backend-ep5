package cl.duoc.rutaexpress.ms_rutaexpress_analytics.service;

import cl.duoc.rutaexpress.ms_rutaexpress_analytics.dto.LoggedEventDTO;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.messaging.event.CatalogItemEvent;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.messaging.event.ShipmentEvent;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * Registro de actividad en memoria: guarda los últimos eventos que llegaron por Kafka (y los mensajes
 * que terminaron en una DLT) para mostrarlos en el frontend. Conserva solo los últimos CAPACITY.
 */
@Service
public class EventLogService {

    public static final int CAPACITY = 200;
    private static final int MAX_DETAIL = 200;

    private final Deque<LoggedEventDTO> events = new ArrayDeque<>();
    private long sequence = 0;

    public synchronized void recordShipment(ShipmentEvent event, String topic, int partition, long offset) {
        add("SHIPMENT", event.eventType(), event.trackingNumber(), event.status(), topic, partition, offset);
    }

    public synchronized void recordCatalog(CatalogItemEvent event, String topic, int partition, long offset) {
        add("CATALOG", event.eventType(), "#" + event.itemId(), event.serviceName(), topic, partition, offset);
    }

    public synchronized void recordDeadLetter(String dltTopic, String originalTopic, String cause,
                                              int partition, long offset) {
        add("DLT", "MENSAJE_FALLIDO", originalTopic, cause, dltTopic, partition, offset);
    }

    /** Los más recientes primero. limit se ajusta entre 1 y CAPACITY. */
    public synchronized List<LoggedEventDTO> latest(int limit) {
        int size = Math.max(1, Math.min(limit, CAPACITY));
        List<LoggedEventDTO> result = new ArrayList<>(size);
        for (LoggedEventDTO event : events) {
            if (result.size() >= size) {
                break;
            }
            result.add(event);
        }
        return result;
    }

    private void add(String source, String eventType, String reference, String detail,
                     String topic, int partition, long offset) {
        String shortDetail = detail == null ? "" : detail.length() > MAX_DETAIL ? detail.substring(0, MAX_DETAIL) + "…" : detail;
        events.addFirst(new LoggedEventDTO(++sequence, Instant.now(), source, eventType, reference,
                shortDetail, topic, partition, offset));
        while (events.size() > CAPACITY) {
            events.removeLast();
        }
    }
}
