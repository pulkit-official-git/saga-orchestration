package com.example.saga.payment.service;

import com.example.saga.enums.PaymentStatus;
import com.example.saga.event.PaymentCancelEvent;
import com.example.saga.event.PaymentRequestEvent;
import com.example.saga.event.PaymentResponseEvent;
import com.example.saga.payment.entity.Payment;
import com.example.saga.payment.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Slf4j
@Transactional
@Service
@RequiredArgsConstructor
public class PaymentService {
    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "payment-requests", groupId = "payment-group")
    public void processPayment(PaymentRequestEvent event) {
        Payment existing = paymentRepository.findByOrderId(event.getOrderId());
        if (existing != null) {
            log.warn("Duplicate payment request orderId={} status={}", event.getOrderId(), existing.getStatus());
            if ("APPROVED".equals(existing.getStatus()) || "REJECTED".equals(existing.getStatus())) {
                PaymentStatus status = "APPROVED".equals(existing.getStatus()) ? PaymentStatus.SUCCESS : PaymentStatus.FAILED;
                afterCommit(() -> kafkaTemplate.send(
                        "payment-responses", event.getOrderId().toString(), new PaymentResponseEvent(event.getOrderId(), status)));
            }
            return;
        }
        boolean isSuccess = event.getAmount() != null && event.getAmount() > 0 && event.getAmount() <= 1000;

        Payment payment = Payment.builder()
                .orderId(event.getOrderId())
                .amount(event.getAmount())
                .status(isSuccess ? "APPROVED" : "REJECTED")
                .build();
        paymentRepository.save(payment);

        PaymentStatus status = isSuccess ? PaymentStatus.SUCCESS : PaymentStatus.FAILED;
        PaymentResponseEvent responseEvent = new PaymentResponseEvent(event.getOrderId(), status);
        afterCommit(() -> kafkaTemplate.send("payment-responses", event.getOrderId().toString(), responseEvent));
        log.info("Processed payment orderId={} amount={} status={}",
                event.getOrderId(), event.getAmount(), payment.getStatus());
    }

    @KafkaListener(topics = "payment-cancels", groupId = "payment-group")
    public void cancelPayment(PaymentCancelEvent event) {
        Payment payment = paymentRepository.findByOrderId(event.getOrderId());
        if (payment != null && "APPROVED".equals(payment.getStatus())) {
            payment.setStatus("REFUNDED");
            paymentRepository.save(payment);
            log.info("Payment refunded orderId={}", event.getOrderId());
        } else {
            log.warn("Skipping payment refund orderId={} status={}",
                    event.getOrderId(), payment != null ? payment.getStatus() : "MISSING");
        }
    }

    private void afterCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }
}
