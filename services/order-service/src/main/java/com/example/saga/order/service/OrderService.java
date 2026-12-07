package com.example.saga.order.service;

import com.example.saga.dto.OrderRequestDto;
import com.example.saga.dto.OrderResponseDto;
import com.example.saga.enums.OrderStatus;
import com.example.saga.event.PaymentRequestEvent;
import com.example.saga.order.entity.Order;
import com.example.saga.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
@RequiredArgsConstructor
public class OrderService {
    private final OrderRepository orderRepository;
    private final KafkaOrderProducer kafkaProducer;

    @Transactional
    public OrderResponseDto createOrder(OrderRequestDto request) {
        Order order = Order.builder()
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .amount(request.getAmount())
                .address(request.getAddress())
                .status(OrderStatus.PENDING)
                .message("Order created, initiating payment...")
                .build();
        
        Order saved = orderRepository.save(order);

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                kafkaProducer.sendPaymentRequest(new PaymentRequestEvent(saved.getId(), saved.getAmount()));
            }
        });


        return new OrderResponseDto(saved.getId(), saved.getStatus(), saved.getMessage());
    }
}
