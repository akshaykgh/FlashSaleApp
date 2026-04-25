package com.flashsale.fraud.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

@Entity
public class TrafficProfile {
    @Id
    private String profileKey;
    private long requestCount;
    private Instant firstSeenAt;
    private Instant lastSeenAt;
    private long minMillisBetweenRequests = Long.MAX_VALUE;

    protected TrafficProfile() {
    }

    public TrafficProfile(String profileKey, Instant now) {
        this.profileKey = profileKey;
        this.firstSeenAt = now;
        this.lastSeenAt = now;
    }

    public void observe(Instant now) {
        if (lastSeenAt != null) {
            minMillisBetweenRequests = Math.min(minMillisBetweenRequests, Math.max(0, now.toEpochMilli() - lastSeenAt.toEpochMilli()));
        }
        requestCount++;
        lastSeenAt = now;
    }

    public long getRequestCount() {
        return requestCount;
    }

    public Instant getFirstSeenAt() {
        return firstSeenAt;
    }

    public long getMinMillisBetweenRequests() {
        return minMillisBetweenRequests == Long.MAX_VALUE ? 60_000 : minMillisBetweenRequests;
    }
}
