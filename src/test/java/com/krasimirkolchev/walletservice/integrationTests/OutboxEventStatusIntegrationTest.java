package com.krasimirkolchev.walletservice.integrationTests;

import com.krasimirkolchev.walletservice.messaging.OutboxEventStatusService;
import com.krasimirkolchev.walletservice.persistence.OutboxEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@TestPropertySource(properties = {"outbox.publisher.max-attempts=3"})
class OutboxEventStatusIntegrationTest extends BaseIntegrationTest {
    @Autowired
    private OutboxEventStatusService statusService;

    @Test
    @Transactional
    void shouldIncrementRetryCountAndMakeEventAvailableAgain() {
        OutboxEvent event = createEvent();
        event.setProcessing(true);

        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        statusService.resetProcessing(saved);

        OutboxEvent current = outboxEventRepository.findById(saved.getId())
                .orElseThrow();

        assertThat(current.isProcessing()).isFalse();
        assertThat(current.getRetryCount()).isEqualTo(1);
        assertThat(current.isFailed()).isFalse();

        assertThat(outboxEventRepository
                .findTop100ByPublishedFalseAndFailedFalseAndProcessingFalseOrderByCreatedAtAsc())
                .extracting(OutboxEvent::getId)
                .contains(saved.getId());
    }

    @Test
    @Transactional
    void shouldMarkEventAsFailedAfterMaximumAttempts() {
        OutboxEvent event = createEvent();
        event.setProcessing(true);
        event.setRetryCount(2);

        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        statusService.resetProcessing(saved);

        OutboxEvent current = outboxEventRepository.findById(saved.getId())
                .orElseThrow();

        assertThat(current.getRetryCount()).isEqualTo(3);
        assertThat(current.isProcessing()).isFalse();
        assertThat(current.isFailed()).isTrue();
        assertThat(current.getFailureReason()).contains("Maximum outbox wallet publishing attempts exceeded");

        assertThat(outboxEventRepository
                .findTop100ByPublishedFalseAndFailedFalseAndProcessingFalseOrderByCreatedAtAsc())
                .extracting(OutboxEvent::getId)
                .doesNotContain(saved.getId());
    }

    @Test
    void shouldMarkEventAsPublished() {
        OutboxEvent event = createEvent();
        event.setProcessing(true);

        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        statusService.markPublished(saved);

        OutboxEvent current = outboxEventRepository.findById(saved.getId())
                .orElseThrow();

        assertThat(current.isPublished()).isTrue();
        assertThat(current.isProcessing()).isFalse();
        assertThat(current.getPublishedAt()).isNotNull();
        assertThat(current.getRetryCount()).isZero();
        assertThat(current.isFailed()).isFalse();
    }

    private OutboxEvent createEvent() {
        return outboxEventRepository.saveAndFlush(
                new OutboxEvent(
                        UUID.randomUUID().toString(),
                        "FUNDS_RESERVED",
                        """
                                {
                                  "eventId": "event-1",
                                  "sagaId": "saga-1"
                                }
                                """
                )
        );
    }
}
