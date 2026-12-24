package com.example.notification_service.listener;

import com.example.notification_service.entity.DeliveryStatus;
import com.example.notification_service.entity.NotificationLog;
import com.example.notification_service.repository.NotificationLogRepository;
import com.example.notification_service.service.EmailService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.mail.MailSendException;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Tests what happens when an order event arrives: no Kafka, no database, no mail server.
 * We call onEvent ourselves with a message, like Kafka would.
 */
@ExtendWith(MockitoExtension.class)
class OrderEventListenerTest {

    private static final UUID EVENT_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

    /** The same JSON that order-checkout sends. */
    private static final String PAYLOAD = """
            {
              "orderNumber": "ORD-1",
              "customerEmail": "umar@example.com",
              "customerName": "Umar",
              "productName": "Demo Phone",
              "quantity": 2,
              "total": "39998.00"
            }
            """;

    @Mock
    private NotificationLogRepository repository;
    @Mock
    private EmailService emailService;

    private OrderEventListener listener;

    @BeforeEach
    void setUp() {
        listener = new OrderEventListener(repository, emailService, new ObjectMapper());
    }

    @Test
    void sendsEmailAndLogsItAsSent() {
        listener.onEvent(message("order.confirmed"));

        verifyEmailSentOnce();

        NotificationLog entry = savedLog();
        assertThat(entry.getEventId()).isEqualTo(EVENT_ID);
        assertThat(entry.getOrderNumber()).isEqualTo("ORD-1");
        assertThat(entry.getRecipientEmail()).isEqualTo("umar@example.com");
        assertThat(entry.getStatus()).isEqualTo(DeliveryStatus.SENT);
        assertThat(entry.getSentAt()).isNotNull();
        assertThat(entry.getAttempts()).isEqualTo(1);
    }

    /** Kafka can deliver the same message twice. The customer must still get only one email. */
    @Test
    void sendsOnlyOneEmailWhenSameEventComesTwice() {
        // First time: not in the table yet. Second time: already there
        when(repository.existsByEventId(EVENT_ID)).thenReturn(false, true);

        listener.onEvent(message("order.confirmed"));
        listener.onEvent(message("order.confirmed"));

        verifyEmailSentOnce();
        savedLog(); // also checks that only one row was saved
    }

    /** The mail server is down: no crash, and the reason is kept. */
    @Test
    void logsAsFailedWhenEmailCannotBeSent() {
        doThrow(new MailSendException("Mail server is down")).when(emailService)
                .sendOrderConfirmed("umar@example.com", "Umar", "ORD-1", "Demo Phone", 2, "39998.00");

        listener.onEvent(message("order.confirmed"));

        NotificationLog entry = savedLog();
        assertThat(entry.getStatus()).isEqualTo(DeliveryStatus.FAILED);
        assertThat(entry.getLastError()).contains("Mail server is down");
        assertThat(entry.getSentAt()).isNull();
    }

    /** No refund email yet, so these events are skipped. Change this test when we add one. */
    @Test
    void skipsRefundedOrders() {
        listener.onEvent(message("order.refunded"));

        verifyNoInteractions(emailService, repository);
    }

    @Test
    void skipsMessageWithoutHeaders() {
        listener.onEvent(new ConsumerRecord<>("order-events", 0, 0L, "1", PAYLOAD));

        verifyNoInteractions(emailService, repository);
    }

    // ---- Helpers ----

    /** A Kafka message like the one OutboxRelay sends. */
    private static ConsumerRecord<String, String> message(String eventType) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("order-events", 0, 0L, "1", PAYLOAD);
        record.headers().add("eventId", EVENT_ID.toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private void verifyEmailSentOnce() {
        verify(emailService, times(1))
                .sendOrderConfirmed("umar@example.com", "Umar", "ORD-1", "Demo Phone", 2, "39998.00");
    }

    private NotificationLog savedLog() {
        ArgumentCaptor<NotificationLog> captor = ArgumentCaptor.forClass(NotificationLog.class);
        verify(repository).save(captor.capture());
        return captor.getValue();
    }
}
