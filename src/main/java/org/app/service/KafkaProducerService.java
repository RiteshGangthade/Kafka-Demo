package org.app.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.app.dto.MessageDto;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {

    private final KafkaTemplate<String, MessageDto> kafkaTemplate;

    @Value("${kafka.topic.name}")
    private String topicName;

    private int messageCount = 0;

    @Scheduled(fixedRate = 5000)
    public void sendMessage() {
        messageCount++;

        MessageDto message = new MessageDto(
                UUID.randomUUID().toString(),
                "Hello Kafka! Message number: " + messageCount,
                System.currentTimeMillis()
        );

        log.info("Sending message: {}", message);

        kafkaTemplate.send(topicName, message.getId(), message);
    }
}
