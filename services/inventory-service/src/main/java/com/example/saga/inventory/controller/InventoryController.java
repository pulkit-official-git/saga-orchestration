package com.example.saga.inventory.controller;

import com.example.saga.inventory.entity.Inventory;
import com.example.saga.inventory.repository.InventoryRepository;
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
@RequestMapping("/inventory")
@RequiredArgsConstructor
public class InventoryController {
    private final InventoryRepository inventoryRepository;

    @GetMapping
    public List<Inventory> listInventory() {
        return inventoryRepository.findAll();
    }

    @GetMapping("/telemetry")
    public Map<String, Object> telemetry() {
        List<Inventory> all = inventoryRepository.findAll();
        return Map.of(
                "service", "inventory-service",
                "total", all.size(),
                "records", all
        );
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Inventory> getByOrderId(@PathVariable UUID orderId) {
        Inventory inventory = inventoryRepository.findByOrderId(orderId);
        return inventory != null ? ResponseEntity.ok(inventory) : ResponseEntity.notFound().build();
    }
}
