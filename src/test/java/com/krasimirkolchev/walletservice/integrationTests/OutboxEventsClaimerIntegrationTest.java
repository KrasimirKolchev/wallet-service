package com.krasimirkolchev.walletservice.integrationTests;

import com.krasimirkolchev.walletservice.messaging.OutboxEventsClaimer;
import com.krasimirkolchev.walletservice.persistence.OutboxEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxEventsClaimerIntegrationTest extends BaseIntegrationTest {
    @Autowired
    private OutboxEventsClaimer outboxEventsClaimer;

    @Test
    void claimEvents_shouldClaimOnlyPendingEvents() {
        OutboxEvent pending = createEvent();

        OutboxEvent published = createEvent();
        published.setPublished(true);

        OutboxEvent processing = createEvent();
        processing.setProcessing(true);

        OutboxEvent failed = createEvent();
        failed.setFailed(true);

        outboxEventRepository.saveAllAndFlush(List.of(pending, published, processing, failed));

        List<OutboxEvent> claimed = outboxEventsClaimer.claimEvents();

        assertThat(claimed)
                .extracting(OutboxEvent::getId)
                .contains(pending.getId());

        assertThat(claimed)
                .extracting(OutboxEvent::getId)
                .doesNotContain(published.getId(), processing.getId(), failed.getId());

        OutboxEvent current = outboxEventRepository.findById(pending.getId())
                .orElseThrow();

        assertThat(current.isProcessing()).isTrue();
    }

    @Test
    void claimEvents_whenMoreThan100Pending_claimsOnlyTheOldest100() {
        List<OutboxEvent> events = new ArrayList<>();
        Instant base = Instant.parse("2026-01-01T00:00:00Z");

        for (int i = 0; i < 105; i++) {
            OutboxEvent event = createEvent();
            event.setCreatedAt(base.plusSeconds(i));
            events.add(event);
        }

        outboxEventRepository.saveAllAndFlush(events);

        List<OutboxEvent> claimed = outboxEventsClaimer.claimEvents();

        assertThat(claimed).hasSize(100);

        List<String> claimedIds = claimed.stream().map(OutboxEvent::getId).toList();
        List<String> newestFive = events.stream()
                .sorted(Comparator.comparing(OutboxEvent::getCreatedAt).reversed())
                .limit(5)
                .map(OutboxEvent::getId)
                .toList();
        assertThat(claimedIds).doesNotContainAnyElementsOf(newestFive);
    }

    @Test
    void claimEvents_previouslyFailedEvent_isNeverReclaimed() {
        OutboxEvent failed = createEvent();
        failed.setFailed(true);
        outboxEventRepository.saveAndFlush(failed);

        List<OutboxEvent> claimed = outboxEventsClaimer.claimEvents();

        assertThat(claimed).isEmpty();
    }

    @Test
    void claimEvents_shouldAllowOnlyOnePublisherToClaimSameEvent() throws Exception {
        OutboxEvent event = createEvent();
        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            CountDownLatch start = new CountDownLatch(1);

            Callable<List<OutboxEvent>> publisher1 = createClaimTask(start);
            Callable<List<OutboxEvent>> publisher2 = createClaimTask(start);
            Future<List<OutboxEvent>> future1 = executor.submit(publisher1);
            Future<List<OutboxEvent>> future2 = executor.submit(publisher2);

            start.countDown();

            List<OutboxEvent> claimedByPublisher1 = future1.get(10, TimeUnit.SECONDS);
            List<OutboxEvent> claimedByPublisher2 = future2.get(10, TimeUnit.SECONDS);

            int totalClaims = countEvent(claimedByPublisher1, saved.getId())
                    +
                    countEvent(claimedByPublisher2, saved.getId());

            assertThat(totalClaims).isEqualTo(1);

            OutboxEvent current = outboxEventRepository.findById(saved.getId())
                    .orElseThrow();

            assertThat(current.isProcessing()).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    private OutboxEvent createEvent() {
        OutboxEvent event = new OutboxEvent(
                UUID.randomUUID().toString(),
                "FUNDS_RESERVED",
                """
                        {
                          "eventId": "event-1",
                          "sagaId": "saga-1"
                        }
                        """
        );

        return event;
    }

    private Callable<List<OutboxEvent>> createClaimTask(CountDownLatch start) {
        return () -> {
            start.await();
            return outboxEventsClaimer.claimEvents();
        };
    }

    private int countEvent(List<OutboxEvent> events, String eventId) {
        return (int) events.stream()
                .filter(event -> event.getId().equals(eventId))
                .count();
    }
}
