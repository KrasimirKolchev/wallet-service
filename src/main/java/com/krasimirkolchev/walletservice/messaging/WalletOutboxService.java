package com.krasimirkolchev.walletservice.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.walletservice.persistence.OutboxEvent;
import com.krasimirkolchev.walletservice.persistence.OutboxEventRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
public class WalletOutboxService {
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Autowired
    public WalletOutboxService(OutboxEventRepository outboxEventRepository, ObjectMapper objectMapper) {
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void save(TradeEvent event) {

        try {
            String payload = objectMapper.writeValueAsString(event);

            OutboxEvent outboxEvent = new OutboxEvent(
                    event.getSagaId(),
                    event.getTradeEventType().name(),
                    payload
            );

            outboxEventRepository.saveAndFlush(outboxEvent);
        } catch (Exception ex) {
            log.error("Unable to create wallet outbox event for sagaId={}", event.getSagaId(), ex);
            throw new RuntimeException("Unable to create wallet outbox event for sagaId=" + event.getSagaId(), ex);
        }
    }
}
