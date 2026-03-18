package com.example.kafka.Service.controller;

import com.example.kafka.Service.dto.Customer;
import com.example.kafka.Service.service.KafkaMessagePublisher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
public class EventController {

    @Autowired
    private KafkaMessagePublisher publisher;

    @GetMapping("/producer/{message}")
    public ResponseEntity<?> sendMessageToTopic(@PathVariable String message){
        try {
            for(int i= 0; i<100; i++) {
                publisher.sendMessage(message);
            }
            return ResponseEntity.ok("message published successfully...");
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }

    }

    @PostMapping("/publish")
    public void sendEventMessage(@RequestBody Customer customer){

        publisher.sendEventMessage(customer);
    }
}
