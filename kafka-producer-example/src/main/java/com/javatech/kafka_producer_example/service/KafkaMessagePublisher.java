package com.javatech.kafka_producer_example.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {

    @Autowired
    private KafkaTemplate<String, Object> template;

    public ResponseEntity<?> sendMessageToTopic(String message){
        CompletableFuture<SendResult<String, Object>> future = template.send("javatech", message);
        future.whenComplete((result,ex)->{

            if(ex==null){
                System.out.println("sent message"+ message+ "with off set"+ result.getRecordMetadata().offset());
            }
            else{
                System.out.println("unable to sent message"+ ex.getMessage());
            }
        });
}
