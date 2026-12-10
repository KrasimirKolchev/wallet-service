package com.krasimirkolchev.walletservice.messaging;

import com.krasimirkolchev.apicommon.event.UserEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class UserEventConsumer {
    private final UserEventProcessor eventProcessor;

    @Autowired
    public UserEventConsumer(UserEventProcessor eventProcessor) {
        this.eventProcessor = eventProcessor;
    }

    @KafkaListener(
            topics = "${spring.kafka.topics.user-events}",
            groupId = "${wallet.user-events.consumer-group}",
            containerFactory = "userEventKafkaListenerFactory"
    )
    public void consume(UserEvent event, Acknowledgment acknowledgment) {
        if (!eventProcessor.process(event)) {
            log.info("Ignoring duplicate user event:{}", event.eventId());
        }

        acknowledgment.acknowledge();
    }
}
