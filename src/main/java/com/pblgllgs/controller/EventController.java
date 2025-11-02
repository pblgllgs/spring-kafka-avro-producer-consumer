package com.pblgllgs.controller;
/*
 *
 * @author pblgl
 * Created on 21-01-2024
 *
 */

import com.pblgllgs.dto.Employee;
import com.pblgllgs.producer.KafkaAvroProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class EventController {

    private final KafkaAvroProducer kafkaAvroProducer;

    @PostMapping("/events")
    public String sendMessage(@RequestBody Employee employee) {
        kafkaAvroProducer.send(employee);
        return "message published !";
    }
}
