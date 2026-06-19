package fr.julien.dbqueue.observability;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/admin")
public class MetricsController {

    private final QueueMetrics metrics;

    public MetricsController(QueueMetrics metrics) {
        this.metrics = metrics;
    }

    @GetMapping("/metrics")
    public QueueMetrics.Snapshot snapshot() {
        return metrics.snapshot();
    }
}
