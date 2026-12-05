package cl.duoc.rutaexpress.ms_rutaexpress_analytics.service;

import cl.duoc.rutaexpress.ms_rutaexpress_analytics.dto.LoggedEventDTO;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.messaging.event.CatalogItemEvent;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.messaging.event.ShipmentEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventLogServiceTest {

    private final EventLogService log = new EventLogService();

    private ShipmentEvent shipment(String tracking) {
        return new ShipmentEvent(ShipmentEvent.CREATED, 1L, tracking, "a@b.cl", "Calle 1", "PENDING", Instant.now());
    }

    @Test
    void entregaLosMasRecientesPrimero() {
        log.recordShipment(shipment("TRK-1"), "rutaexpress.shipments.events", 0, 1L);
        log.recordCatalog(new CatalogItemEvent(CatalogItemEvent.CREATED, 7L, "Express", new BigDecimal("100"), 5, Instant.now()),
                "rutaexpress.catalog.events", 1, 2L);

        List<LoggedEventDTO> latest = log.latest(10);

        assertEquals(2, latest.size());
        assertEquals("CATALOG", latest.get(0).source());
        assertEquals("#7", latest.get(0).reference());
        assertEquals("SHIPMENT", latest.get(1).source());
        assertEquals("TRK-1", latest.get(1).reference());
        assertTrue(latest.get(0).sequence() > latest.get(1).sequence());
    }

    @Test
    void conservaSoloLosUltimosEventos() {
        for (int i = 0; i < EventLogService.CAPACITY + 30; i++) {
            log.recordShipment(shipment("TRK-" + i), "t", 0, i);
        }

        List<LoggedEventDTO> all = log.latest(1000);

        assertEquals(EventLogService.CAPACITY, all.size());
        assertEquals("TRK-" + (EventLogService.CAPACITY + 29), all.get(0).reference());
    }

    @Test
    void respetaElLimiteSolicitado() {
        for (int i = 0; i < 5; i++) {
            log.recordShipment(shipment("TRK-" + i), "t", 0, i);
        }
        assertEquals(3, log.latest(3).size());
        assertEquals(1, log.latest(0).size());
    }

    @Test
    void registraLosMensajesFallidos() {
        log.recordDeadLetter("rutaexpress.shipments.events.DLT", "rutaexpress.shipments.events", "JSON inválido", 0, 4L);

        LoggedEventDTO event = log.latest(1).get(0);
        assertEquals("DLT", event.source());
        assertEquals("rutaexpress.shipments.events", event.reference());
        assertEquals("JSON inválido", event.detail());
    }
}
