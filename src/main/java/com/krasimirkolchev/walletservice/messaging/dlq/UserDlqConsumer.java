package com.krasimirkolchev.walletservice.messaging.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.krasimirkolchev.apicommon.enums.UserEventType;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.enums.DlqEventCategory;
import com.krasimirkolchev.walletservice.persistence.dlq.WalletDlqEvent;
import com.krasimirkolchev.walletservice.persistence.dlq.WalletDlqRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class UserDlqConsumer {
    private final WalletDlqRepository repository;
    private final ObjectMapper objectMapper;

    @Autowired
    public UserDlqConsumer(WalletDlqRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "user.events.DLQ",
            groupId = "wallet-dlq-group",
            containerFactory = "userEventKafkaListenerFactory"
    )
    public void consume(UserEvent event,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.EXCEPTION_MESSAGE) String error) {
        try {
            String payload = objectMapper.writeValueAsString(event);

            WalletDlqEvent dlqEvent = new WalletDlqEvent(
                    event.eventId(),
                    null,
                    DlqEventCategory.USER_EVENT,
                    UserEventType.CREATED.name(),
                    topic,
                    payload,
                    error
            );

            repository.saveAndFlush(dlqEvent);

            log.error("[WALLET DLQ] eventId={} userId={} error={}",
                    event.eventId(), event.userId(), error);
        } catch (Exception ex) {
            log.error("CRITICAL: Wallet DLQ persistence failed for eventId={}", event.eventId(), ex);
        }
    }
}