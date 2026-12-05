package cl.duoc.rutaexpress.ms_rutaexpress_analytics.messaging.consumer;

import cl.duoc.rutaexpress.ms_rutaexpress_analytics.messaging.event.CatalogItemEvent;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.service.AnalyticsService;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Consumidor del tópico de catálogo (compactado: puede traer tombstones con value null, que se ignoran). */
@Component
public class CatalogEventsListener {

    private static final Logger log = LoggerFactory.getLogger(CatalogEventsListener.class);

    private final AnalyticsService analytics;
    private final EventLogService eventLog;

    public CatalogEventsListener(AnalyticsService analytics, EventLogService eventLog) {
        this.analytics = analytics;
        this.eventLog = eventLog;
    }

    @KafkaListener(topics = "${app.kafka.topics.catalog-events}",
            groupId = "${app.kafka.groups.analytics}",
            containerFactory = "catalogFactory")
    public void onEvent(ConsumerRecord<String, CatalogItemEvent> record) {
        if (record.value() == null) {
            log.debug("Tombstone ignorado ({}-{}@{}, key={})", record.topic(), record.partition(),
                    record.offset(), record.key());
            return;
        }
        analytics.registerCatalogItem(record.value());
        eventLog.recordCatalog(record.value(), record.topic(), record.partition(), record.offset());
        log.info("ANALÍTICA catálogo '{}' (itemId={}, partición {}, offset {})", record.value().serviceName(),
                record.value().itemId(), record.partition(), record.offset());
    }
}
