package com.krasimirkolchev.walletservice.integrationTests;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.walletservice.messaging.WalletEventsOutboxPublisher;
import com.krasimirkolchev.walletservice.persistence.OutboxEvent;
import com.krasimirkolchev.walletservice.messaging.WalletOutboxService;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.krasimirkolchev.walletservice.common.WalletTestsCommon.createTradeEvent;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class WalletOutboxKafkaIntegrationTest extends BaseIntegrationTest {
    @Autowired
    private WalletOutboxService outboxService;
    @Autowired
    private WalletEventsOutboxPublisher outboxPublisher;
    @Value("${spring.kafka.topics.wallet-events}")
    private String walletEventsTopic;

    @Test
    void save_shouldPersistOutboxEvent() {
        TradeEvent event = createTradeEvent();
        outboxService.save(event);
        List<OutboxEvent> events = outboxEventRepository.findAll();

        assertThat(events).hasSize(1);

        OutboxEvent saved = events.get(0);

        assertThat(saved.getAggregateId()).isEqualTo(event.getSagaId());
        assertThat(saved.getEventType()).isEqualTo(event.getTradeEventType().name());
        assertThat(saved.getPayload()).isNotBlank();
        assertThat(saved.isPublished()).isFalse();
        assertThat(saved.isProcessing()).isFalse();
        assertThat(saved.getRetryCount()).isZero();
        assertThat(saved.getCreatedAt()).isNotNull();
    }

    @Test
    void shouldPublishOutboxEventToKafkaWithCorrectContents() {
        TradeEvent event = createTradeEvent();

        outboxService.save(event);

        outboxEventRepository.findAll().stream().findFirst().orElseThrow();
        OutboxEvent outboxEvent = findOutboxEvent(event.getSagaId());

        assertThat(outboxEvent.getAggregateId()).isEqualTo(event.getSagaId());
        assertThat(outboxEvent.getEventType()).isEqualTo(event.getTradeEventType().name());
        assertThat(outboxEvent.getPayload()).isNotBlank();
        assertThat(outboxEvent.getCreatedAt()).isNotNull();
        assertThat(outboxEvent.isPublished()).isFalse();
        assertThat(outboxEvent.isProcessing()).isFalse();
        assertThat(outboxEvent.getRetryCount()).isZero();
        assertThat(outboxEvent.isFailed()).isFalse();
        assertThat(outboxEvent.getPublishedAt()).isNull();

        outboxPublisher.publish();

        ConsumerRecord<String, TradeEvent> record = awaitForKafkaRecord(event.getSagaId(), Duration.ofSeconds(10));

        assertThat(record).as("Kafka event for sagaId " + event.getSagaId()).isNotNull();
        assertThat(record.key()).isEqualTo(event.getSagaId());

        TradeEvent receivedEvent = record.value();

        assertThat(receivedEvent.getEventId()).isEqualTo(event.getEventId());
        assertThat(receivedEvent.getSagaId()).isEqualTo(event.getSagaId());
        assertThat(receivedEvent.getTradeEventType()).isEqualTo(event.getTradeEventType());
        assertThat(receivedEvent.getKeycloakId()).isEqualTo(event.getKeycloakId());
        assertThat(receivedEvent.getFromCurrency()).isEqualTo(event.getFromCurrency());
        assertThat(receivedEvent.getToCurrency()).isEqualTo(event.getToCurrency());
        assertThat(receivedEvent.getQuantity()).isEqualByComparingTo(event.getQuantity());
        assertThat(receivedEvent.getReceivedQty()).isEqualByComparingTo(event.getReceivedQty());
        assertThat(receivedEvent.getCreatedAt()).isEqualTo(event.getCreatedAt());
        assertThat(receivedEvent.getReason()).isEqualTo(event.getReason());

        OutboxEvent publishedEvent = outboxEventRepository.findById(outboxEvent.getId())
                .orElseThrow();

        assertThat(publishedEvent.isPublished()).isTrue();
        assertThat(publishedEvent.isProcessing()).isFalse();
        assertThat(publishedEvent.getRetryCount()).isZero();
        assertThat(publishedEvent.isFailed()).isFalse();
        assertThat(publishedEvent.getPublishedAt()).isNotNull();
        assertThat(publishedEvent.getPublishedAt()).isAfterOrEqualTo(publishedEvent.getCreatedAt());
    }

    @Test
    void shouldNotPublishAlreadyPublishedEvent() throws JsonProcessingException {
        String aggregateId = UUID.randomUUID().toString();
        TradeEvent tradeEvent = createTradeEvent();

        OutboxEvent event = new OutboxEvent(
                aggregateId,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(tradeEvent));

        event.setPublished(true);
        event.setProcessing(false);
        event.setFailed(false);
        event.setPublishedAt(Instant.now());

        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        outboxPublisher.publish();

        OutboxEvent current = outboxEventRepository.findById(saved.getId())
                .orElseThrow();

        assertThat(current.isPublished()).isTrue();
        assertThat(current.isProcessing()).isFalse();
        assertThat(current.isFailed()).isFalse();
        assertThat(current.getRetryCount()).isZero();
    }

    @Test
    void shouldNotPublishEventCurrentlyBeingProcessed() throws JsonProcessingException {
        String aggregateId = UUID.randomUUID().toString();
        TradeEvent tradeEvent = createTradeEvent();

        OutboxEvent event = new OutboxEvent(
                aggregateId,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(tradeEvent));

        event.setPublished(false);
        event.setProcessing(true);
        event.setFailed(false);
        event.setRetryCount(0);

        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        outboxPublisher.publish();

        OutboxEvent current = outboxEventRepository.findById(saved.getId())
                .orElseThrow();

        assertThat(current.isPublished()).isFalse();
        assertThat(current.isProcessing()).isTrue();
        assertThat(current.isFailed()).isFalse();
        assertThat(current.getRetryCount()).isZero();
    }

    @Test
    void shouldMarkUnsupportedEventTypeAsFailed() {
        String aggregateId = UUID.randomUUID().toString();

        OutboxEvent event = new OutboxEvent(
                aggregateId,
                "UNKNOWN",
                """
                        {
                          "eventId": "event-id",
                          "sagaId": "saga-id",
                          "tradeEventType": "UNKNOWN",
                          "userId": "user-id",
                          "fromCurrency": "USD",
                          "toCurrency": "EUR",
                          "quantity": 100,
                          "receivedQty": 100,
                          "timestamp": "2026-08-26T08:29:24.932Z",
                          "reason": null
                        }
                        """);

        OutboxEvent saved = outboxEventRepository.saveAndFlush(event);

        outboxPublisher.publish();

        OutboxEvent current = outboxEventRepository.findById(saved.getId())
                .orElseThrow();

        assertThat(current.isPublished()).isFalse();
        assertThat(current.isProcessing()).isFalse();
        assertThat(current.getRetryCount()).isZero();
        assertThat(current.getPublishedAt()).isNull();
        assertThat(current.isFailed()).isTrue();
        assertThat(current.getFailureReason()).contains("Invalid TradeEvent payload");

        ConsumerRecord<String, TradeEvent> record = awaitForKafkaRecord(aggregateId, Duration.ofSeconds(3));

        assertThat(record).isNull();
    }

    @Test
    void shouldPublishMultiplePendingEvents() throws JsonProcessingException {
        String aggregateId1 = UUID.randomUUID().toString();
        String aggregateId2 = UUID.randomUUID().toString();
        String aggregateId3 = UUID.randomUUID().toString();

        OutboxEvent event1 = new OutboxEvent(
                aggregateId1,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(createTradeEvent()));
        OutboxEvent event2 = new OutboxEvent(
                aggregateId2,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(createTradeEvent()));
        OutboxEvent event3 = new OutboxEvent(
                aggregateId3,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(createTradeEvent()));

        outboxEventRepository.saveAllAndFlush(List.of(event1, event2, event3));

        outboxPublisher.publish();

        await().atMost(Duration.ofSeconds(10))
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(() -> {

                    OutboxEvent current1 = outboxEventRepository.findById(event1.getId())
                            .orElseThrow();

                    OutboxEvent current2 = outboxEventRepository.findById(event2.getId())
                            .orElseThrow();

                    OutboxEvent current3 = outboxEventRepository.findById(event3.getId())
                            .orElseThrow();

                    assertThat(current1.isPublished()).isTrue();
                    assertThat(current2.isPublished()).isTrue();
                    assertThat(current3.isPublished()).isTrue();

                    assertThat(current1.isProcessing()).isFalse();
                    assertThat(current2.isProcessing()).isFalse();
                    assertThat(current3.isProcessing()).isFalse();

                    assertThat(current1.isFailed()).isFalse();
                    assertThat(current2.isFailed()).isFalse();
                    assertThat(current3.isFailed()).isFalse();
                });

        assertThat(awaitForKafkaRecord(aggregateId1, Duration.ofSeconds(10))).isNotNull();
        assertThat(awaitForKafkaRecord(aggregateId2, Duration.ofSeconds(10))).isNotNull();
        assertThat(awaitForKafkaRecord(aggregateId3, Duration.ofSeconds(10))).isNotNull();
    }

    @Test
    void shouldPublishAfterKafkaRestart() throws Exception {
        String aggregateId = UUID.randomUUID().toString();
        TradeEvent tradeEvent = createTradeEvent();

        OutboxEvent event = new OutboxEvent(
                aggregateId,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(tradeEvent));

        OutboxEvent savedEvent = outboxEventRepository.saveAndFlush(event);

        disableKafka();

        outboxPublisher.publish();

        enableKafka();

        outboxPublisher.publish();

        await().atMost(Duration.ofSeconds(10))
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    OutboxEvent current = outboxEventRepository.findById(savedEvent.getId())
                            .orElseThrow();
                    assertThat(current.isPublished()).isTrue();
                    assertThat(current.isProcessing()).isFalse();
                    assertThat(current.isFailed()).isFalse();
                });

        ConsumerRecord<String, TradeEvent> record = awaitForKafkaRecord(aggregateId, Duration.ofSeconds(10));
        assertThat(record).isNotNull();
    }

    @Test
    void shouldRetryOutboxEventAfterKafkaConnectionIsRestored() throws Exception {
        String aggregateId = UUID.randomUUID().toString();
        TradeEvent tradeEvent = createTradeEvent();

        OutboxEvent event = new OutboxEvent(
                aggregateId,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(tradeEvent)
        );

        OutboxEvent savedEvent = outboxEventRepository.saveAndFlush(event);

        disableKafka();
        assertThat(savedEvent.isPublished()).isFalse();
        assertThat(savedEvent.isProcessing()).isFalse();
        assertThat(savedEvent.isFailed()).isFalse();
        assertThat(savedEvent.getRetryCount()).isZero();
        assertThat(savedEvent.getPublishedAt()).isNull();

        try {
            outboxPublisher.publish();

            await().atMost(Duration.ofSeconds(10))
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> {
                        OutboxEvent current = outboxEventRepository.findById(savedEvent.getId())
                                .orElseThrow();

                        assertThat(current.isPublished()).isFalse();
                        assertThat(current.isProcessing()).isFalse();
                        assertThat(current.isFailed()).isFalse();
                        assertThat(current.getRetryCount()).isGreaterThanOrEqualTo(1);
                        assertThat(current.getPublishedAt()).isNull();
                    });
        } finally {
            enableKafka();
        }

        outboxPublisher.publish();

        await().atMost(Duration.ofSeconds(10))
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    OutboxEvent current = outboxEventRepository.findById(savedEvent.getId())
                            .orElseThrow();

                    assertThat(current.isPublished()).isTrue();
                    assertThat(current.isProcessing()).isFalse();
                    assertThat(current.isFailed()).isFalse();
                });

        ConsumerRecord<String, TradeEvent> record = awaitForKafkaRecord(aggregateId, Duration.ofSeconds(10));
        assertThat(record).isNotNull();
    }


    @Test
    void shouldResetProcessingAndIncrementRetryCountWhenKafkaIsUnavailable() throws Exception {
        String aggregateId = UUID.randomUUID().toString();
        TradeEvent tradeEvent = createTradeEvent();

        OutboxEvent event = new OutboxEvent(
                aggregateId,
                "TRADE_REQUESTED",
                objectMapper.writeValueAsString(tradeEvent));

        OutboxEvent savedEvent = outboxEventRepository.saveAndFlush(event);

        disableKafka();

        assertThat(savedEvent.isPublished()).isFalse();
        assertThat(savedEvent.isProcessing()).isFalse();
        assertThat(savedEvent.isFailed()).isFalse();
        assertThat(savedEvent.getRetryCount()).isZero();
        assertThat(savedEvent.getPublishedAt()).isNull();

        try {
            outboxPublisher.publish();

            await().atMost(Duration.ofSeconds(10))
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> {
                        OutboxEvent current = outboxEventRepository.findById(savedEvent.getId())
                                .orElseThrow();

                        assertThat(current.isPublished()).isFalse();
                        assertThat(current.isProcessing()).isFalse();
                        assertThat(current.isFailed()).isFalse();
                        assertThat(current.getRetryCount()).isGreaterThanOrEqualTo(1);
                        assertThat(current.getPublishedAt()).isNull();
                    });

        } finally {
            enableKafka();
        }
    }

    private static void disableKafka() throws IOException {
        kafkaProxy.toxics().bandwidth("kafka-downstream", ToxicDirection.DOWNSTREAM, 0);
        kafkaProxy.toxics().bandwidth("kafka-upstream", ToxicDirection.UPSTREAM, 0);
    }

    private static void enableKafka() throws IOException {
        kafkaProxy.toxics().get("kafka-downstream").remove();
        kafkaProxy.toxics().get("kafka-upstream").remove();
    }

    private OutboxEvent findOutboxEvent(String sagaId) {
        return outboxEventRepository.findAll()
                .stream()
                .filter(event -> event.getAggregateId().equals(sagaId))
                .findFirst()
                .orElseThrow();
    }

    private ConsumerRecord<String, TradeEvent> awaitForKafkaRecord(String aggregateId, Duration timeout) {
        Map<String, Object> properties = new HashMap<>();

        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "wallet-outbox-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        properties.put(JsonDeserializer.VALUE_DEFAULT_TYPE, TradeEvent.class.getName());
        properties.put(JsonDeserializer.TRUSTED_PACKAGES, "com.krasimirkolchev.apicommon");

        ConsumerFactory<String, TradeEvent> consumerFactory = new DefaultKafkaConsumerFactory<>(properties);

        try (Consumer<String, TradeEvent> consumer = consumerFactory.createConsumer()) {
            consumer.subscribe(List.of(walletEventsTopic));

            long deadline = System.nanoTime() + timeout.toNanos();

            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, TradeEvent> records = consumer.poll(Duration.ofMillis(250));

                for (ConsumerRecord<String, TradeEvent> record : records) {
                    if (aggregateId.equals(record.key())) {
                        return record;
                    }
                }
            }
            return null;
        }
    }

}
