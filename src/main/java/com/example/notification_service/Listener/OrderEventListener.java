package com.example.notification_service.Listener;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Slf4j
@Component
public class OrderEventListener {

    @KafkaListener(topics = "order-events")
    public void onEvent(ConsumerRecord<String, String> record) {
        String eventId = header(record, "eventId");
        String eventType = header(record, "eventType");
        log.info("Got {} event {} for order {}: {}",
                eventType, eventId, record.key(), record.value());
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}