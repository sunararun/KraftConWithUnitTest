package com.kafka.kraft.pro.controller.listener;

import lombok.AllArgsConstructor;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

@Configuration
@AllArgsConstructor
public class CustomKafListener {
    private final KafkaProperties kafkaProperties;
    @Bean
    public ConsumerFactory<Integer,String> consumerFactory(){
       return new DefaultKafkaConsumerFactory<>(kafkaProperties.buildAdminProperties());
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Integer,String> containerFactory(){
      var factory =  new ConcurrentKafkaListenerContainerFactory<Integer,String>();
      factory.setConsumerFactory(consumerFactory());
      return factory;
    }
}
