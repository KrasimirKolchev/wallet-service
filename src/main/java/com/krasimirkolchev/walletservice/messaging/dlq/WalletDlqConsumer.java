package com.krasimirkolchev.walletservice.messaging.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.walletservice.enums.DlqEventCategory;
import com.krasimirkolchev.walletservice.persistence.dlq.WalletDlqRepository;
import com.krasimirkolchev.walletservice.persistence.dlq.WalletDlqEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class WalletDlqConsumer {
    private final WalletDlqRepository repository;
    private final ObjectMapper objectMapper;

    @Autowired
    public WalletDlqConsumer(
            WalletDlqRepository repository,
            ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(
            topics = "trade.events.DLQ",
            groupId = "wallet-dlq-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(TradeEvent event,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.EXCEPTION_MESSAGE) String error) {

        try {
            String payload = objectMapper.writeValueAsString(event);

            WalletDlqEvent dlqEvent = new WalletDlqEvent(
                    event.getEventId(),
                    event.getSagaId(),
                    DlqEventCategory.TRADE_EVENT,
                    event.getTradeEventType().name(),
                    topic,
                    payload,
                    error
            );

            repository.saveAndFlush(dlqEvent);

            log.info("[WALLET DLQ] eventId:{} sagaId:{} type:{} error:{}",
                    event.getEventId(), event.getSagaId(), event.getTradeEventType(), error);

        } catch (Exception ex) {
            log.error("CRITICAL: Wallet DLQ persistence failed for eventId:{}", event.getEventId(), ex);
        }
    }

}
