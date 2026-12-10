package com.krasimirkolchev.walletservice.persistence;

import jakarta.persistence.*;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "inbox_events")
@Getter
@Setter
@NoArgsConstructor
@EqualsAndHashCode
public class InboxEvent {
    @Id
    @Column(name = "event_id", nullable = false)
    private String eventId;
    @Column(name = "received_at", nullable = false)
    private Instant receivedAt;

    public InboxEvent(String eventId){
        this.eventId = eventId;
        this.receivedAt = Instant.now();
    }
}
