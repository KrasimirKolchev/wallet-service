package com.krasimirkolchev.walletservice.persistence.dlq;

import com.krasimirkolchev.walletservice.enums.DlqEventCategory;
import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;

@Entity
@Table(name = "wallet_dlq_events")
@Getter
@Setter
@NoArgsConstructor
@EqualsAndHashCode
public class WalletDlqEvent {
    @Id
    private String eventId;
    @Column(name = "saga_id")
    private String sagaId;
    @Enumerated(EnumType.STRING)
    @Column(name = "event_category", nullable = false)
    private DlqEventCategory eventCategory;
    @Column(name = "event_type")
    private String eventType;
    @Column(name = "topic")
    private String topic;
    @Column(columnDefinition = "TEXT")
    private String payload;
    @Column(name = "error_message")
    private String errorMessage;
    @Column(name = "failed_at")
    private Instant failedAt;
    @Column(nullable = false)
    private boolean reprocessed;

    public WalletDlqEvent(
            String eventId,
            String sagaId,
            DlqEventCategory eventCategory,
            String eventType,
            String topic,
            String payload,
            String errorMessage) {
        this.eventId = eventId;
        this.sagaId = sagaId;
        this.eventCategory = eventCategory;
        this.eventType = eventType;
        this.topic = topic;
        this.payload = payload;
        this.errorMessage = errorMessage;
        this.failedAt = Instant.now();
        this.reprocessed = false;
    }
}