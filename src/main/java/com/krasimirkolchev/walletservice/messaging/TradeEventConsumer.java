package com.krasimirkolchev.walletservice.messaging;

import com.krasimirkolchev.apicommon.event.TradeEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class TradeEventConsumer {
    private final TradeEventProcessor eventProcessor;

    @Autowired
    public TradeEventConsumer(TradeEventProcessor eventProcessor) {
        this.eventProcessor = eventProcessor;
        }

    @KafkaListener(
            topics = "${spring.kafka.topics.trade-events}",
            groupId = "${wallet.trade-events.consumer-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(TradeEvent event, Acknowledgment acknowledgement) {

        if (!eventProcessor.process(event)) {
            log.warn("Ignoring duplicate trade event {}", event.getEventId());
        }

        acknowledgement.acknowledge();
    }
}
