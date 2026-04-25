package com.flashsale.gateway.api;

import com.flashsale.gateway.analytics.AnalyticsProjection;
import com.flashsale.gateway.analytics.AnalyticsSnapshot;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@CrossOrigin(origins = "${ui.allowed-origin:http://localhost:4200}")
public class AnalyticsController {
    private final AnalyticsProjection projection;

    public AnalyticsController(AnalyticsProjection projection) {
        this.projection = projection;
    }

    @GetMapping("/analytics/snapshot")
    public AnalyticsSnapshot snapshot() {
        return projection.snapshot();
    }
}
