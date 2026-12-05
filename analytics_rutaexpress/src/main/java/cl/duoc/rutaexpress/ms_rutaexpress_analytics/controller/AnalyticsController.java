package cl.duoc.rutaexpress.ms_rutaexpress_analytics.controller;

import cl.duoc.rutaexpress.ms_rutaexpress_analytics.dto.AnalyticsSummaryDTO;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.dto.LoggedEventDTO;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.service.EventLogService;
import cl.duoc.rutaexpress.ms_rutaexpress_analytics.service.AnalyticsService;
import org.springframework.http.ResponseEntity;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** GET /api/v1/analytics/summary -> métricas calculadas a partir de los eventos Kafka (requiere JWT). */
@RestController
@RequestMapping("/api/v1/analytics")
public class AnalyticsController {

    private final AnalyticsService service;
    private final EventLogService eventLog;

    public AnalyticsController(AnalyticsService service, EventLogService eventLog) {
        this.service = service;
        this.eventLog = eventLog;
    }

    @GetMapping("/summary")
    public ResponseEntity<AnalyticsSummaryDTO> summary() {
        return ResponseEntity.ok(service.summary());
    }

    /** GET /api/v1/analytics/events?limit=100 -> registro de actividad (más recientes primero). */
    @GetMapping("/events")
    public ResponseEntity<List<LoggedEventDTO>> events(@RequestParam(defaultValue = "100") int limit) {
        return ResponseEntity.ok(eventLog.latest(limit));
    }
}
