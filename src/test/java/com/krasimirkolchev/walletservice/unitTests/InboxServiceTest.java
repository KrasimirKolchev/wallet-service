package com.krasimirkolchev.walletservice.unitTests;

import com.krasimirkolchev.walletservice.persistence.InboxEventRepository;
import com.krasimirkolchev.walletservice.service.InboxService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class InboxServiceTest {
    @Mock
    private InboxEventRepository inboxEventRepository;
    @InjectMocks
    private InboxService inboxService;

    @Test
    void register_shouldReturnTrue_whenEventIsInserted() {
        String eventId = "event-1";

        when(inboxEventRepository.insertIfAbsent(eq(eventId), any(Instant.class)))
                .thenReturn(1);

        boolean result = inboxService.register(eventId);

        assertTrue(result);

        verify(inboxEventRepository).insertIfAbsent(eq(eventId), any(Instant.class));
    }

    @Test
    void register_shouldReturnFalse_whenEventAlreadyExists() {
        String eventId = "event-1";

        when(inboxEventRepository.insertIfAbsent(eq(eventId), any(Instant.class)))
                .thenReturn(0);

        boolean result = inboxService.register(eventId);

        assertFalse(result);

        verify(inboxEventRepository).insertIfAbsent(eq(eventId), any(Instant.class));
    }
}