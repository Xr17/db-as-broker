package fr.julien.dbqueue.observability;

import fr.julien.dbqueue.core.Job;
import fr.julien.dbqueue.features.DlqFeature;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/admin")
public class AdminController {

    private final ReplayService replayService;
    private final DlqFeature dlqFeature;

    public AdminController(ReplayService replayService, DlqFeature dlqFeature) {
        this.replayService = replayService;
        this.dlqFeature = dlqFeature;
    }

    /**
     * POST /admin/replay?type=price_recompute&category=apparel&from=…&to=…
     * Dates au format ISO-8601 (ex : {@code 2026-05-21T00:00:00Z}).
     */
    @PostMapping("/replay")
    public Map<String, Object> replay(@RequestParam String type,
                                       @RequestParam String category,
                                       @RequestParam String from,
                                       @RequestParam String to) {
        long modified = replayService.replayFailed(
            type, category, Instant.parse(from), Instant.parse(to));
        return Map.of("modified", modified);
    }

    /** GET /admin/dlq?type=price_recompute&limit=50 — pour la démo ou l'UI. */
    @GetMapping("/dlq")
    public List<Job> dlq(@RequestParam String type,
                          @RequestParam(defaultValue = "50") int limit) {
        return dlqFeature.listFailed(type, limit);
    }
}
