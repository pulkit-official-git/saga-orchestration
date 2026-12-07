package com.example.saga.delivery.controller;

import com.example.saga.delivery.entity.Delivery;
import com.example.saga.delivery.repository.DeliveryRepository;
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
@RequestMapping("/deliveries")
@RequiredArgsConstructor
public class DeliveryController {
    private final DeliveryRepository deliveryRepository;

    @GetMapping
    public List<Delivery> listDeliveries() {
        return deliveryRepository.findAll();
    }

    @GetMapping("/telemetry")
    public Map<String, Object> telemetry() {
        List<Delivery> all = deliveryRepository.findAll();
        return Map.of(
                "service", "delivery-service",
                "total", all.size(),
                "records", all
        );
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Delivery> getByOrderId(@PathVariable UUID orderId) {
        Delivery delivery = deliveryRepository.findByOrderId(orderId);
        return delivery != null ? ResponseEntity.ok(delivery) : ResponseEntity.notFound().build();
    }
}
