package com.example.saga.order.service;

import com.example.saga.enums.*;
import com.example.saga.event.*;
import com.example.saga.order.entity.Order;
import com.example.saga.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Optional;

@Slf4j
@Transactional
@Service
@RequiredArgsConstructor
public class KafkaOrderConsumer {
    private final OrderRepository orderRepository;
    private final KafkaOrderProducer kafkaProducer;

    @KafkaListener(topics = "payment-responses", groupId = "order-group")
    public void handlePaymentResponse(PaymentResponseEvent event) {
        Optional<Order> orderOpt = orderRepository.findById(event.getOrderId());
        if (orderOpt.isEmpty()) {
            log.warn("Payment response for unknown orderId={}", event.getOrderId());
            return;
        }
        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING || !"PAYMENT_REQUESTED".equals(order.getStage())) {
            log.warn("Ignoring out-of-order/duplicate payment response orderId={} status={} stage={}",
                    order.getId(), order.getStatus(), order.getStage());
            return;
        }
        if (event.getStatus() == PaymentStatus.SUCCESS) {
            order.setStage("INVENTORY_REQUESTED");
            order.setMessage("Payment successful. Requesting inventory...");
            orderRepository.save(order);
            afterCommit(() -> kafkaProducer.sendInventoryRequest(
                    new InventoryRequestEvent(order.getId(), order.getProductId(), order.getQuantity())));
            log.info("Order stage -> INVENTORY_REQUESTED orderId={}", order.getId());
        } else {
            order.setStatus(OrderStatus.CANCELLED);
            order.setStage("CANCELLED");
            order.setMessage("Payment failed. Order cancelled.");
            orderRepository.save(order);
            log.info("Order cancelled at payment step orderId={}", order.getId());
        }
    }

    @KafkaListener(topics = "inventory-responses", groupId = "order-group")
    public void handleInventoryResponse(InventoryResponseEvent event) {
        Optional<Order> orderOpt = orderRepository.findById(event.getOrderId());
        if (orderOpt.isEmpty()) {
            log.warn("Inventory response for unknown orderId={}", event.getOrderId());
            return;
        }
        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING || !"INVENTORY_REQUESTED".equals(order.getStage())) {
            log.warn("Ignoring out-of-order/duplicate inventory response orderId={} status={} stage={}",
                    order.getId(), order.getStatus(), order.getStage());
            return;
        }
        if (event.getStatus() == InventoryStatus.SUCCESS) {
            order.setStage("DELIVERY_REQUESTED");
            order.setMessage("Inventory reserved. Arranging delivery...");
            orderRepository.save(order);
            afterCommit(() -> kafkaProducer.sendDeliveryRequest(
                    new DeliveryRequestEvent(order.getId(), order.getAddress())));
            log.info("Order stage -> DELIVERY_REQUESTED orderId={}", order.getId());
        } else {
            order.setStatus(OrderStatus.CANCELLED);
            order.setStage("CANCELLED");
            order.setMessage("Inventory reservation failed. Refunding payment and cancelling order.");
            orderRepository.save(order);
            afterCommit(() -> kafkaProducer.sendPaymentCancel(new PaymentCancelEvent(order.getId())));
            log.info("Order cancelled at inventory step; payment refund triggered orderId={}", order.getId());
        }
    }

    @KafkaListener(topics = "delivery-responses", groupId = "order-group")
    public void handleDeliveryResponse(DeliveryResponseEvent event) {
        Optional<Order> orderOpt = orderRepository.findById(event.getOrderId());
        if (orderOpt.isEmpty()) {
            log.warn("Delivery response for unknown orderId={}", event.getOrderId());
            return;
        }
        Order order = orderOpt.get();
        if (order.getStatus() != OrderStatus.PENDING) {
            return;
        }
        if (event.getStatus() == DeliveryStatus.SUCCESS) {
            order.setStatus(OrderStatus.COMPLETED);
            order.setMessage("Order completed successfully.");
            orderRepository.save(order);
            log.info("Order completed successfully orderId={}", order.getId());
        } else {
            order.setStatus(OrderStatus.CANCELLED);
            order.setMessage("Delivery failed. Restocking, refunding, and cancelling order.");
            orderRepository.save(order);
            afterCommit(() -> {
                kafkaProducer.sendInventoryCancel(new InventoryCancelEvent(order.getId()));
                kafkaProducer.sendPaymentCancel(new PaymentCancelEvent(order.getId()));
            });
            log.info("Order cancelled at delivery step; restock & refund triggered orderId={}", order.getId());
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
