package com.example.notification_service.event;

public record OrderEvent(
        String orderNumber,
        String customerEmail,
        String customerName,
        String productName,
        int quantity,
        String total) {
}