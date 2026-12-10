package com.krasimirkolchev.walletservice.integrationTests;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.krasimirkolchev.walletservice.persistence.InboxEventRepository;
import com.krasimirkolchev.walletservice.persistence.OutboxEventRepository;
import com.krasimirkolchev.walletservice.persistence.ReservationRepository;
import com.krasimirkolchev.walletservice.persistence.WalletRepository;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.UUID;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@ActiveProfiles("test")
@Tag("integration")
public abstract class BaseIntegrationTest {

    static final Network network = Network.newNetwork();

    static final ToxiproxyContainer toxiproxy =
            new ToxiproxyContainer(
                    DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.9.0"))
                    .withNetwork(network);

    static final MySQLContainer<?> mysql =
            new MySQLContainer<>("mysql:8.0")
                    .withDatabaseName("wallet_test")
                    .withUsername("root")
                    .withPassword("password");

    static final ConfluentKafkaContainer kafka =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                    .withNetwork(network)
                    .withNetworkAliases("kafka")
                    .withListener("kafka:19092", () -> kafkaProxyAddress());

    protected static Proxy kafkaProxy;

    static {
        mysql.start();
        toxiproxy.start();

        createKafkaProxy();

        kafka.start();
    }

    private static void createKafkaProxy() {
        try {
            ToxiproxyClient client = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());

            kafkaProxy = client.createProxy(
                    "kafka",
                    "0.0.0.0:8666",
                    "kafka:19092"
            );
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create Kafka Toxiproxy proxy", e);
        }
    }

    private static String kafkaProxyAddress() {
        return toxiproxy.getHost() + ":" + toxiproxy.getMappedPort(8666);
    }

    protected static String kafkaBootstrapServers() {
        return kafkaProxyAddress();
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> mysql.getJdbcUrl() + "?useAffectedRows=true");
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);

        registry.add("spring.flyway.url", mysql::getJdbcUrl);
        registry.add("spring.flyway.user", mysql::getUsername);
        registry.add("spring.flyway.password", mysql::getPassword);

        registry.add("spring.kafka.bootstrap-servers", BaseIntegrationTest::kafkaBootstrapServers);
        registry.add("wallet.trade-events.consumer-group", () -> "wallet-group-it-" + UUID.randomUUID());
        registry.add("wallet.user-events.consumer-group", () -> "wallet-user-group-it-" + UUID.randomUUID());
    }

    @Autowired
    protected OutboxEventRepository outboxEventRepository;

    @Autowired
    protected InboxEventRepository inboxEventRepository;

    @Autowired
    protected WalletRepository walletRepository;

    @Autowired
    protected ReservationRepository reservationRepository;

    @Autowired
    protected ObjectMapper objectMapper;


    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        inboxEventRepository.deleteAll();
        walletRepository.deleteAll();
        reservationRepository.deleteAll();
    }
}