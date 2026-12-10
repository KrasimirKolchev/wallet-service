package com.krasimirkolchev.walletservice.integrationTests;

import com.krasimirkolchev.apicommon.enums.TradeEventType;
import com.krasimirkolchev.apicommon.enums.UserEventType;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.enums.DlqEventCategory;
import com.krasimirkolchev.walletservice.persistence.dlq.WalletDlqEvent;
import com.krasimirkolchev.walletservice.persistence.dlq.WalletDlqRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.krasimirkolchev.walletservice.common.WalletTestsCommon.KEYCLOAK_ID;
import static com.krasimirkolchev.walletservice.common.WalletTestsCommon.USER_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
class WalletDlqConsumersIntegrationTest extends BaseIntegrationTest {
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;
    @Autowired
    private WalletDlqRepository dlqRepository;

    @BeforeEach
    void setUp() {
        dlqRepository.deleteAll();
    }

    @Test
    void tradeDlqConsumer_persistsDeadLetteredTradeEventWithTradeCategory() {
        String eventId = UUID.randomUUID().toString();
        String sagaId = UUID.randomUUID().toString();

        TradeEvent event = new TradeEvent();
        event.setEventId(eventId);
        event.setSagaId(sagaId);
        event.setTradeEventType(TradeEventType.TRADE_REQUESTED);
        event.setKeycloakId("keycloakId-1");
        event.setFromCurrency("USD");
        event.setToCurrency("EUR");
        event.setCreatedAt(Instant.now());

        ProducerRecord<String, Object> record = new ProducerRecord<>("trade.events.DLQ", sagaId, event);
        record.headers().add(new RecordHeader(
                KafkaHeaders.EXCEPTION_MESSAGE, "Simulated failure".getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(record);

        await().atMost(Duration.ofSeconds(15))
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    List<WalletDlqEvent> events = dlqRepository.findAll();
                    WalletDlqEvent found = events.stream()
                            .filter(e -> e.getEventId().equals(eventId))
                            .findFirst()
                            .orElseThrow();

                    assertThat(found.getSagaId()).isEqualTo(sagaId);
                    assertThat(found.getEventCategory()).isEqualTo(DlqEventCategory.TRADE_EVENT);
                    assertThat(found.getEventType()).isEqualTo(TradeEventType.TRADE_REQUESTED.name());
                    assertThat(found.getErrorMessage()).isEqualTo("Simulated failure");
                    assertThat(found.isReprocessed()).isFalse();
                });
    }

    @Test
    void userDlqConsumer_persistsDeadLetteredUserEventWithUserCategoryAndNullSagaId() {
        String eventId = UUID.randomUUID().toString();
        UserEvent event = new UserEvent(
                eventId,
                UserEventType.CREATED,
                USER_ID,
                KEYCLOAK_ID,
                "username",
                "email@test.com",
                null,
                Instant.now());

        ProducerRecord<String, Object> record = new ProducerRecord<>("user.events.DLQ", KEYCLOAK_ID, event);
        record.headers().add(new RecordHeader(
                KafkaHeaders.EXCEPTION_MESSAGE, "Simulated user failure".getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(record);

        await().atMost(Duration.ofSeconds(15))
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    List<WalletDlqEvent> events = dlqRepository.findAll();
                    WalletDlqEvent found = events.stream()
                            .filter(e -> e.getEventId().equals(eventId))
                            .findFirst()
                            .orElseThrow();

                    assertThat(found.getSagaId()).isNull();
                    assertThat(found.getEventCategory()).isEqualTo(DlqEventCategory.USER_EVENT);
                    assertThat(found.getEventType()).isEqualTo(UserEventType.CREATED.name());
                    assertThat(found.getErrorMessage()).isEqualTo("Simulated user failure");
                });
    }
}