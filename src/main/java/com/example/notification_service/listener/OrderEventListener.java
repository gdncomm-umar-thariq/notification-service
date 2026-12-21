package com.example.notification_service.listener;

import com.example.notification_service.entity.DeliveryStatus;
import com.example.notification_service.entity.NotificationLog;
import com.example.notification_service.event.OrderEvent;
import com.example.notification_service.repository.NotificationLogRepository;
import com.example.notification_service.service.EmailService;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

@Slf4j
@Component
public class OrderEventListener {

    private final NotificationLogRepository repository;
    private final EmailService emailService;
    private final ObjectMapper objectMapper;

    public OrderEventListener(NotificationLogRepository repository,
                              EmailService emailService,
                              ObjectMapper objectMapper) {
        this.repository = repository;
        this.emailService = emailService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "order-events")
    public void onEvent(ConsumerRecord<String, String> record) {
        String eventId = header(record, "eventId");
        String eventType = header(record, "eventType");

        if (!"order.confirmed".equals(eventType)) {
            log.info("Skipping {} event {}", eventType, eventId);
            return;
        }

        UUID id = UUID.fromString(eventId);
        if (repository.existsByEventId(id)) {
            log.info("Already handled event {}, skipping", eventId);
            return;
        }

        OrderEvent event = objectMapper.readValue(record.value(), OrderEvent.class);

        NotificationLog entry = new NotificationLog();
        entry.setEventId(id);
        entry.setOrderNumber(event.orderNumber());
        entry.setRecipientEmail(event.customerEmail());
        entry.setAttempts(1);

        try {
            emailService.sendOrderConfirmed(event.customerEmail(), event.customerName(),
                    event.orderNumber(), event.productName(), event.quantity(), event.total());
            entry.setStatus(DeliveryStatus.SENT);
            entry.setSentAt(Instant.now());
            log.info("Sent confirmation for {}", event.orderNumber());
        } catch (Exception e) {
            entry.setStatus(DeliveryStatus.FAILED);
            entry.setLastError(e.getMessage());
            log.error("Email failed for {}", event.orderNumber(), e);
        }

        repository.save(entry);
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}