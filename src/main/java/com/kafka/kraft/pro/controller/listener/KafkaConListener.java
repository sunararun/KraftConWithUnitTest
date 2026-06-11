package com.kafka.kraft.pro.controller.listener;

import com.kafka.kraft.pro.controller.service.MessageProcessor;
import lombok.AllArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import static com.kafka.kraft.pro.controller.constant.KafkaConstant.NEW_TOPIC;


@Component
@AllArgsConstructor
public class KafkaConListener {
    private final MessageProcessor messageProcessor;
    @KafkaListener(topics = NEW_TOPIC,groupId = "2")
    public void consumeRecord(ConsumerRecord<Integer,String > consumerRecord){
        messageProcessor.processMessage(consumerRecord);

    }
}
