package com.kafka.kraft.pro.controller.errorHandler;

import lombok.AllArgsConstructor;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.List;

import static com.kafka.kraft.pro.controller.constant.KafkaConstant.DLT_TOPIC;
import static com.kafka.kraft.pro.controller.constant.KafkaConstant.PRO_RETRY_TOPIC;


@Configuration
@AllArgsConstructor
public class CustomErrorHandler {
    private final KafkaTemplate<Integer,String> kafkaTemplate;

    @Bean
    public DefaultErrorHandler errorHandler(){
        FixedBackOff backOff = new FixedBackOff(1_000,2L);
        DefaultErrorHandler handler = new DefaultErrorHandler(backOff);
        retryable(handler);
        return handler;
    }

    private static void retryable(DefaultErrorHandler handler) {
        var replayableError = List.of(RuntimeException.class);
        var nonReplayableError = List.of(DataAccessException.class);
        replayableError.forEach(handler::addRetryableExceptions);
        nonReplayableError.forEach(handler::addNotRetryableExceptions);
    }

    @Bean
    public DeadLetterPublishingRecoverer publishingRecoverer(){
        return new DeadLetterPublishingRecoverer(kafkaTemplate,(consumerRecord, e) -> {
            if (e instanceof RuntimeException){
                return new TopicPartition(PRO_RETRY_TOPIC,consumerRecord.partition());
            }else {
                return new TopicPartition(DLT_TOPIC,consumerRecord.partition());
            }
        });
    }

    @Bean
    public ConsumerRecordRecoverer recordRecoverer(){
        return (consumerRecord, e) -> {
            if (e instanceof RuntimeException){
                System.out.println("RuntimeException");
            }
            if (e instanceof DataAccessException){
                System.out.println("DataAccessException");
            }
        };
    }
}
