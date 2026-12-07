package com.example.saga.order.controller;

import com.example.saga.dto.OrderRequestDto;
import com.example.saga.dto.OrderResponseDto;
import com.example.saga.order.entity.Order;
import com.example.saga.order.repository.OrderRepository;
import com.example.saga.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {
    private final OrderService orderService;
    private final OrderRepository orderRepository;

    @PostMapping
    public ResponseEntity<OrderResponseDto> createOrder(@RequestBody OrderRequestDto request) {
        return ResponseEntity.ok(orderService.createOrder(request));
    }

    @GetMapping
    public List<Order> listOrders() {
        return orderRepository.findAll();
    }

    @GetMapping("/telemetry")
    public Map<String, Object> telemetry() {
        List<Order> all = orderRepository.findAll();
        return Map.of(
                "service", "order-service",
                "total", all.size(),
                "orders", all
        );
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Order> getOrder(@PathVariable UUID orderId) {
        return orderRepository.findById(orderId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
