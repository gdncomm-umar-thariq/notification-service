package com.example.notification_service.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Service
public class EmailService {

    private final JavaMailSender mailSender;
    private final String from;

    public EmailService(JavaMailSender mailSender,
                        @Value("${notification.mail.from}") String from) {
        this.mailSender = mailSender;
        this.from = from;
    }

    public void sendOrderConfirmed(String to, String name, String orderNumber,
                                   String productName, int quantity, String total) {
        SimpleMailMessage msg = new SimpleMailMessage();
        msg.setFrom(from);
        msg.setTo(to);
        msg.setSubject("Order confirmed: " + orderNumber);
        msg.setText("Hi " + name + ",\n\n"
                + "Your order " + orderNumber + " is confirmed.\n"
                + productName + " x " + quantity + "\n"
                + "Total: INR " + total + "\n\n"
                + "Thanks for shopping with us!");
        mailSender.send(msg);
    }
}