package com.krasimirkolchev.walletservice.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;

@Repository
public interface InboxEventRepository extends JpaRepository<InboxEvent, String> {

    @Modifying
    @Query(value = """
        INSERT INTO inbox_events (event_id, received_at)
        VALUES (:eventId, :receivedAt)
        ON DUPLICATE KEY UPDATE event_id = event_id
        """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") String eventId, @Param("receivedAt") Instant receivedAt);

    @Modifying(clearAutomatically = true)
    @Query(value = """
        DELETE FROM inbox_events e
        WHERE e.received_at < :threshold
    """, nativeQuery = true)
    int deleteReceivedAtOlderThan(@Param("threshold") Instant threshold);
}
