package org.app.service;

import lombok.extern.slf4j.Slf4j;
import org.app.dto.MessageDto;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class KafkaConsumerService {

    @KafkaListener(topics = "${kafka.topic.name}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(MessageDto message) {
        log.info("Received message: {}", message);
        log.info("Message ID: {}", message.getId());
        log.info("Message Content: {}", message.getContent());
        log.info("Message Timestamp: {}", message.getTimestamp());
    }
}
