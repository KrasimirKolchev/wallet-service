package com.krasimirkolchev.walletservice.persistence;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;

@Entity
@Table(name = "outbox_events")
@Getter
@Setter
@NoArgsConstructor
@ToString
public class OutboxEvent {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;
    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;
    @Column(name = "event_type", nullable = false)
    private String eventType;
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", columnDefinition = "json", nullable = false)
    private String payload;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
    @Column(name = "published", nullable = false)
    private boolean published;
    @Column(name = "published_at")
    private Instant publishedAt;
    @Column(name = "processing", nullable = false)
    private boolean processing;
    @Column(name = "retry_count", nullable = false)
    private int retryCount;
    @Column(name = "failed", nullable = false)
    private boolean failed;
    @Column(name = "failure_reason")
    private String failureReason;

    public OutboxEvent(
            String aggregateId,
            String eventType,
            String payload) {
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payload = payload;
        this.createdAt = Instant.now();
        this.published = false;
        this.processing = false;
        this.retryCount = 0;
        this.failed = false;
    }
}
