package com.example.saga.inventory.service;

import com.example.saga.enums.InventoryStatus;
import com.example.saga.event.InventoryCancelEvent;
import com.example.saga.event.InventoryRequestEvent;
import com.example.saga.event.InventoryResponseEvent;
import com.example.saga.inventory.entity.Inventory;
import com.example.saga.inventory.repository.InventoryRepository;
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
public class InventoryService {
    private final InventoryRepository inventoryRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "inventory-requests", groupId = "inventory-group")
    public void reserveInventory(InventoryRequestEvent event) {
        Inventory existing = inventoryRepository.findByOrderId(event.getOrderId());
        if (existing != null) {
            log.warn("Duplicate inventory request orderId={} status={}", event.getOrderId(), existing.getStatus());
            if ("ALLOCATED".equals(existing.getStatus()) || "FAILED".equals(existing.getStatus())) {
                InventoryStatus status = "ALLOCATED".equals(existing.getStatus())
                        ? InventoryStatus.SUCCESS : InventoryStatus.FAILED;
                afterCommit(() -> kafkaTemplate.send(
                        "inventory-responses", event.getOrderId().toString(),
                        new InventoryResponseEvent(event.getOrderId(), status)));
            }
            return;
        }
        boolean isSuccess = event.getProductId() != null
                && !event.getProductId().trim().isEmpty()
                && !event.getProductId().startsWith("OUT_OF_STOCK");

        Inventory inventory = Inventory.builder()
                .orderId(event.getOrderId())
                .productId(event.getProductId())
                .allocatedQuantity(event.getQuantity())
                .status(isSuccess ? "ALLOCATED" : "FAILED")
                .build();
        inventoryRepository.save(inventory);

        InventoryStatus status = isSuccess ? InventoryStatus.SUCCESS : InventoryStatus.FAILED;
        InventoryResponseEvent responseEvent = new InventoryResponseEvent(event.getOrderId(), status);
        afterCommit(() -> kafkaTemplate.send("inventory-responses", event.getOrderId().toString(), responseEvent));
        log.info("Processed inventory orderId={} productId={} qty={} status={}",
                event.getOrderId(), event.getProductId(), event.getQuantity(), inventory.getStatus());
    }

    @KafkaListener(topics = "inventory-cancels", groupId = "inventory-group")
    public void cancelInventory(InventoryCancelEvent event) {
        Inventory inventory = inventoryRepository.findByOrderId(event.getOrderId());
        if (inventory != null && "ALLOCATED".equals(inventory.getStatus())) {
            inventory.setStatus("RESTOCKED");
            inventoryRepository.save(inventory);
            log.info("Inventory restocked orderId={}", event.getOrderId());
        } else {
            log.warn("Skipping inventory restock orderId={} status={}",
                    event.getOrderId(), inventory != null ? inventory.getStatus() : "MISSING");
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
