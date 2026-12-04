package ru.yandex.practicum.inventory.service;

import java.util.List;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.inventory.dto.*;
import ru.yandex.practicum.inventory.entity.Inventory;
import ru.yandex.practicum.inventory.exception.InventoryConflictException;
import ru.yandex.practicum.inventory.exception.NotFoundException;
import ru.yandex.practicum.inventory.repository.InventoryRepository;

@Service
@Transactional(readOnly = true)
public class InventoryService {
    private final InventoryRepository repository;

    public InventoryService(InventoryRepository repository) {
        this.repository = repository;
    }

    public List<InventoryDto> list() {
        return repository.findAll().stream().map(InventoryService::toDto).toList();
    }

    public InventoryDto get(Long productId) {
        return toDto(requireInventory(productId));
    }

    @Transactional
    public InventoryDto create(UpdateInventoryRequest request) {
        try {
            return toDto(repository.saveAndFlush(new Inventory(request.productId(), request.quantity())));
        } catch (DataIntegrityViolationException conflict) {
            throw new InventoryConflictException("Складская запись уже существует: " + request.productId(), conflict);
        }
    }

    @Transactional
    public InventoryDto update(UpdateInventoryRequest request) {
        Inventory inventory = requireInventory(request.productId());
        inventory.updateQuantity(request.quantity());
        return toDto(inventory);
    }

    @Transactional
    public ReserveResponse reserve(ReserveRequest request) {
        Inventory inventory = requireInventory(request.productId());
        inventory.reserve(request.quantity());
        return new ReserveResponse(true, inventory.getAvailableQuantity(), "Товар зарезервирован");
    }

    @Transactional
    public ReserveResponse release(ReserveRequest request) {
        Inventory inventory = requireInventory(request.productId());
        inventory.release(request.quantity());
        return new ReserveResponse(true, inventory.getAvailableQuantity(), "Резерв снят");
    }

    private Inventory requireInventory(Long productId) {
        return repository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException("Складская запись не найдена: " + productId));
    }

    private static InventoryDto toDto(Inventory item) {
        return new InventoryDto(item.getId(), item.getProductId(), item.getQuantity(),
                item.getReservedQuantity(), item.getAvailableQuantity());
    }
}
