package com.kafka.kraft.pro.controller.listener;

import com.kafka.kraft.pro.controller.constant.ProductStatus;
import com.kafka.kraft.pro.controller.pojo.Product;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.ObjectMapper;

import java.util.concurrent.ExecutionException;

import static com.kafka.kraft.pro.controller.constant.KafkaConstant.NEW_TOPIC;


@TestPropertySource(properties = {"spring.config.location=classpath:application-test.properties"})
@SpringBootTest(webEnvironment =  SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(ports = 9092,topics = NEW_TOPIC)
class KafkaConListenerTest {
    @Autowired
    private KafkaTemplate<Integer,String> kafkaTemplate;
    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;
    @Autowired
    private ObjectMapper objectMapper;

    private final KafkaListenerEndpointRegistry endpointRegistry = new KafkaListenerEndpointRegistry();

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container: endpointRegistry.getAllListenerContainers()){
            ContainerTestUtils.waitForAssignment(container,embeddedKafkaBroker.getPartitionsPerTopic());
        }
    }

    @AfterEach
    void tearDown() {
        embeddedKafkaBroker.destroy();
    }

    @Test
    void consumeRecord() throws ExecutionException, InterruptedException {
        String jsonString = objectMapper.writeValueAsString(new Product(354, "XYZ"
                , "ABC", ProductStatus.AVAILABLE));
        var send = kafkaTemplate.send(NEW_TOPIC, jsonString);
        System.out.println("completed ->>>>>>>>>>> " + send.get().getProducerRecord().value());
    }
}