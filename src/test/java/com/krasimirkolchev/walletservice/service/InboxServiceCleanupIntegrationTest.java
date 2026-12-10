package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.walletservice.integrationTests.BaseIntegrationTest;
import com.krasimirkolchev.walletservice.persistence.InboxEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class InboxServiceCleanupIntegrationTest extends BaseIntegrationTest {
    @Autowired
    private InboxService inboxService;

    @Test
    void cleanupInboxEvents_deletesOnlyEventsOlderThanThirtyDays() {
        InboxEvent old = new InboxEvent("old-event");
        old.setReceivedAt(Instant.now().minus(31, ChronoUnit.DAYS));

        InboxEvent recent = new InboxEvent("recent-event");
        recent.setReceivedAt(Instant.now().minus(1, ChronoUnit.DAYS));

        inboxEventRepository.saveAllAndFlush(List.of(old, recent));

        inboxService.cleanupInboxEvents();

        assertThat(inboxEventRepository.existsById("old-event")).isFalse();
        assertThat(inboxEventRepository.existsById("recent-event")).isTrue();
    }

    @Test
    void cleanupInboxEvents_noEventsOlderThanThreshold_deletesNothing() {
        InboxEvent recent = new InboxEvent("recent-event-2");
        recent.setReceivedAt(Instant.now().minus(1, ChronoUnit.DAYS));

        inboxEventRepository.saveAndFlush(recent);

        inboxService.cleanupInboxEvents();

        assertThat(inboxEventRepository.existsById("recent-event-2")).isTrue();
    }
}