package com.flashsale.simulation.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "simulation")
public record SimulationProperties(
        boolean enabled,
        int users,
        int requestsPerSecond,
        int durationSeconds,
        double botRatio,
        double duplicateRatio,
        String productId
) {
}
