package com.krasimirkolchev.walletservice.unitTests;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.enums.TradeEventType;
import com.krasimirkolchev.walletservice.messaging.WalletOutboxService;
import com.krasimirkolchev.walletservice.persistence.OutboxEvent;
import com.krasimirkolchev.walletservice.persistence.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static com.krasimirkolchev.walletservice.common.WalletTestsCommon.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WalletOutboxServiceTest {
    @Mock
    private OutboxEventRepository outboxEventRepository;
    @Mock
    private ObjectMapper objectMapper;
    @InjectMocks
    private WalletOutboxService outboxService;

    @Test
    void save_shouldCreateOutboxEventWithExpectedDefaults() throws Exception {
        TradeEvent event = createTradeEvent();

        when(objectMapper.writeValueAsString(event)).thenReturn("{\"sagaId\":\"saga-1\"}");

        outboxService.save(event);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);

        verify(outboxEventRepository).saveAndFlush(captor.capture());

        OutboxEvent saved = captor.getValue();

        assertThat(saved.getAggregateId()).isEqualTo(SAGA_ID);
        assertThat(saved.getEventType()).isEqualTo(TradeEventType.TRADE_REQUESTED.name());
        assertThat(saved.getPayload()).isEqualTo("{\"sagaId\":\"saga-1\"}");
        assertThat(saved.getCreatedAt()).isNotNull();
        assertThat(saved.isPublished()).isFalse();
        assertThat(saved.getPublishedAt()).isNull();
        assertThat(saved.isProcessing()).isFalse();
        assertThat(saved.getRetryCount()).isZero();
        assertThat(saved.isFailed()).isFalse();
        assertThat(saved.getFailureReason()).isNull();

        verify(objectMapper).writeValueAsString(event);
    }

    @Test
    void save_shouldThrowWhenEventCannotBeSerialized() throws Exception {
        TradeEvent event = createTradeEvent();

        RuntimeException serializationException = new RuntimeException("serialization failed");

        when(objectMapper.writeValueAsString(event)).thenThrow(serializationException);

        RuntimeException exception = assertThrows(RuntimeException.class,
                () -> outboxService.save(event)
        );

        assertThat(exception)
                .hasMessage("Unable to create wallet outbox event for sagaId=" + SAGA_ID)
                .hasCause(serializationException);

        verify(outboxEventRepository, never()).saveAndFlush(any());
    }
}