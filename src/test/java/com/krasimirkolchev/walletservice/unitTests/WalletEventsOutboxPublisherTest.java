package com.krasimirkolchev.walletservice.unitTests;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.walletservice.messaging.OutboxEventStatusService;
import com.krasimirkolchev.walletservice.messaging.OutboxEventsClaimer;
import com.krasimirkolchev.walletservice.messaging.WalletEventsOutboxPublisher;
import com.krasimirkolchev.walletservice.persistence.OutboxEvent;
import com.krasimirkolchev.walletservice.persistence.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WalletEventsOutboxPublisherTest {
    @Mock
    private OutboxEventRepository eventRepository;
    @Mock
    private OutboxEventsClaimer outboxEventsClaimer;
    @Mock
    private OutboxEventStatusService outboxEventStatusService;
    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;
    @Mock
    private ObjectMapper objectMapper;
    private WalletEventsOutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new WalletEventsOutboxPublisher(
                outboxEventsClaimer,
                outboxEventStatusService,
                kafkaTemplate,
                objectMapper
        );

        ReflectionTestUtils.setField(publisher, "topic", "wallet-events");
    }

    @Test
    void shouldDoNothingWhenThereAreNoEvents() {
        when(outboxEventsClaimer.claimEvents()).thenReturn(List.of());

        publisher.publish();

        verify(outboxEventsClaimer).claimEvents();
        verifyNoInteractions(kafkaTemplate);
        verifyNoInteractions(outboxEventStatusService);
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldPublishEventAndMarkItAsPublished() throws Exception {
        OutboxEvent event = mock(OutboxEvent.class);
        TradeEvent tradeEvent = mock(TradeEvent.class);

        when(event.getPayload()).thenReturn("{}");
        when(event.getAggregateId()).thenReturn("saga-123");

        when(objectMapper.readValue("{}", TradeEvent.class)).thenReturn(tradeEvent);

        SendResult<String, Object> sendResult = mock(SendResult.class);

        CompletableFuture<SendResult<String, Object>> future =
                CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send("wallet-events", "saga-123", tradeEvent)).thenReturn(future);
        when(outboxEventsClaimer.claimEvents()).thenReturn(List.of(event));

        publisher.publish();

        verify(kafkaTemplate).send("wallet-events", "saga-123", tradeEvent);
        verify(outboxEventStatusService).markPublished(event);
        verify(outboxEventStatusService, never()).markAsFailed(any(), anyString());
        verify(outboxEventStatusService, never()).resetProcessing(any());
    }

    @Test
    void shouldMarkEventAsFailedWhenPayloadIsInvalid() throws Exception {
        OutboxEvent event = mock(OutboxEvent.class);

        when(event.getId()).thenReturn("event-123");
        when(event.getEventType()).thenReturn("TradeCreated");
        when(event.getPayload()).thenReturn("invalid-json");

        when(outboxEventsClaimer.claimEvents()).thenReturn(List.of(event));

        JsonProcessingException exception = new JsonProcessingException("invalid JSON") {};

        when(objectMapper.readValue("invalid-json", TradeEvent.class)).thenThrow(exception);

        publisher.publish();

        verify(outboxEventStatusService).markAsFailed(
                        eq(event),
                        contains("Invalid TradeEvent payload:")
                );

        verifyNoInteractions(kafkaTemplate);
        verify(outboxEventStatusService, never()).markPublished(any());
        verify(outboxEventStatusService, never()).resetProcessing(any());
    }

    @Test
    void shouldResetProcessingWhenKafkaPublishingFails() throws Exception {
        OutboxEvent event = mock(OutboxEvent.class);
        TradeEvent tradeEvent = mock(TradeEvent.class);

        when(event.getPayload()).thenReturn("{}");
        when(event.getAggregateId()).thenReturn("saga-123");
        when(objectMapper.readValue("{}", TradeEvent.class)).thenReturn(tradeEvent);

        CompletableFuture<SendResult<String, Object>> failedFuture = new CompletableFuture<>();

        failedFuture.completeExceptionally(new RuntimeException("Kafka unavailable"));

        when(kafkaTemplate.send("wallet-events", "saga-123", tradeEvent)).thenReturn(failedFuture);
        when(outboxEventsClaimer.claimEvents()).thenReturn(List.of(event));

        publisher.publish();

        verify(outboxEventStatusService).resetProcessing(event);
        verify(outboxEventStatusService, never()).markPublished(any());
        verify(outboxEventStatusService, never()).markAsFailed(any(), anyString());
    }
}