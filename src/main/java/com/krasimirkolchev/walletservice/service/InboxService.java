package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.walletservice.persistence.InboxEventRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

@Slf4j
@Service
public class InboxService {
    private final InboxEventRepository inboxEventRepository;

    @Autowired
    public InboxService(InboxEventRepository inboxEventRepository) {
        this.inboxEventRepository = inboxEventRepository;
    }

    @Transactional
    public boolean register(String eventId) {
        return inboxEventRepository.insertIfAbsent(eventId, Instant.now()) == 1;
    }

    @Transactional
    @Scheduled(cron = "0 0 0 * * *")
    void cleanupInboxEvents() {
        try {
            int deleted = inboxEventRepository
                    .deleteReceivedAtOlderThan(Instant.now().minus(30, ChronoUnit.DAYS));
            log.info("Successfully deleted {} inbox events older than 30 days", deleted);
        } catch (DataIntegrityViolationException e) {
            log.error("Unable to delete inbox events older than 30 days");
        }
    }
}
