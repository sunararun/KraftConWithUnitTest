package com.kafka.kraft.pro.controller.service;

import com.kafka.kraft.pro.controller.pojo.Product;
import lombok.AllArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

@Service
@AllArgsConstructor
public class MessageProcessor {
    private final ObjectMapper objectMapper;
    public void processMessage(ConsumerRecord<Integer, String> consumerRecord) {
        Product product = objectMapper.readValue(consumerRecord.value(), Product.class);
        switch (product.productStatus()){
            case AVAILABLE -> {
                saveProduct(product);
            }
            case NOT_AVAILABLE -> {
                validateProduct(product);
                saveProduct(product);
            }
        }
    }

    private void validateProduct(Product product) {
        System.out.println("validated " + product);
    }

    private void saveProduct(Product product) {
        System.out.println("product saved " + product);
    }
}
