package com.example.saga.payment.controller;

import com.example.saga.payment.entity.Payment;
import com.example.saga.payment.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/payments")
@RequiredArgsConstructor
public class PaymentController {
    private final PaymentRepository paymentRepository;

    @GetMapping
    public List<Payment> listPayments() {
        return paymentRepository.findAll();
    }

    @GetMapping("/telemetry")
    public Map<String, Object> telemetry() {
        List<Payment> all = paymentRepository.findAll();
        return Map.of(
                "service", "payment-service",
                "total", all.size(),
                "records", all
        );
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Payment> getByOrderId(@PathVariable UUID orderId) {
        Payment payment = paymentRepository.findByOrderId(orderId);
        return payment != null ? ResponseEntity.ok(payment) : ResponseEntity.notFound().build();
    }
}
