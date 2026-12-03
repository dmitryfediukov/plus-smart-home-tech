package ru.yandex.practicum.inventory.entity;

import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Inventory {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private Long productId;
    private int quantity;
    private int reservedQuantity;
    @Version
    private Long version;

    public Inventory(Long productId, int quantity) {
        this.productId = productId;
        this.quantity = quantity;
    }

    public int getAvailableQuantity() {
        return quantity - reservedQuantity;
    }

    public void updateQuantity(int quantity) {
        if (quantity < reservedQuantity) {
            throw new IllegalArgumentException("Общее количество не может быть меньше зарезервированного");
        }
        this.quantity = quantity;
    }

    public void reserve(int amount) {
        if (amount > getAvailableQuantity()) {
            throw new ru.yandex.practicum.inventory.exception.InsufficientStockException(
                    "Недостаточно товара для резервирования: " + productId);
        }
        reservedQuantity += amount;
    }

    public void release(int amount) {
        if (amount > reservedQuantity) {
            throw new IllegalArgumentException("Снимаемое количество превышает резерв товара: " + productId);
        }
        reservedQuantity -= amount;
    }
}
