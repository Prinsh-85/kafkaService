package com.example.kafka.Service.service;

import com.example.kafka.Service.dto.Customer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {

    @Autowired
    private KafkaTemplate<String, Object> template;

    public void sendMessage(String message) {
        CompletableFuture<SendResult<String, Object>> future = template.send("javaTechie-2", message);
        future.whenComplete((SendResult<String, Object>result,Throwable ex)->{
           if(ex == null){
               System.out.println(message + "," +result.getRecordMetadata().offset());
           }else{
               System.out.println(message + "," + ex.getMessage());
           }
        });
    }

    public void sendEventMessage(Customer customer) {
        try{
        CompletableFuture<SendResult<String, Object>> future = template.send("javaTechie-2", customer);
        future.whenComplete((SendResult<String, Object>result,Throwable ex)->{
            if(ex == null){
                System.out.println(customer.toString() + "," +result.getRecordMetadata().offset());
            }else{
                System.out.println(customer.toString() + "," + ex.getMessage());
            }
        });} catch (Exception e) {
            System.out.println("ERROR : " + e.getMessage());
        }
    }
}
