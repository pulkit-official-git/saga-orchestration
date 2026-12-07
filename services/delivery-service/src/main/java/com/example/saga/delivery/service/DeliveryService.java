package com.example.saga.delivery.service;

import com.example.saga.delivery.entity.Delivery;
import com.example.saga.delivery.repository.DeliveryRepository;
import com.example.saga.enums.DeliveryStatus;
import com.example.saga.event.DeliveryRequestEvent;
import com.example.saga.event.DeliveryResponseEvent;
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
public class DeliveryService {
    private final DeliveryRepository deliveryRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "delivery-requests", groupId = "delivery-group")
    public void arrangeDelivery(DeliveryRequestEvent event) {
        Delivery existing = deliveryRepository.findByOrderId(event.getOrderId());
        if (existing != null) {
            log.warn("Duplicate delivery request orderId={} status={}", event.getOrderId(), existing.getStatus());
            DeliveryStatus status = "SCHEDULED".equals(existing.getStatus())
                    ? DeliveryStatus.SUCCESS : DeliveryStatus.FAILED;
            afterCommit(() -> kafkaTemplate.send(
                    "delivery-responses", event.getOrderId().toString(),
                    new DeliveryResponseEvent(event.getOrderId(), status)));
            return;
        }
        boolean isSuccess = event.getAddress() != null
                && !event.getAddress().contains("NOWHERE");

        Delivery delivery = Delivery.builder()
                .orderId(event.getOrderId())
                .address(event.getAddress())
                .status(isSuccess ? "SCHEDULED" : "FAILED")
                .build();
        deliveryRepository.save(delivery);

        DeliveryStatus status = isSuccess ? DeliveryStatus.SUCCESS : DeliveryStatus.FAILED;
        DeliveryResponseEvent responseEvent = new DeliveryResponseEvent(event.getOrderId(), status);
        afterCommit(() -> kafkaTemplate.send("delivery-responses", event.getOrderId().toString(), responseEvent));
        log.info("Processed delivery orderId={} address={} status={}",
                event.getOrderId(), event.getAddress(), delivery.getStatus());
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
