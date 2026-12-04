package ru.yandex.practicum.order.service;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;

import feign.FeignException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ru.yandex.practicum.order.client.InventoryClient;
import ru.yandex.practicum.order.client.InventoryClient.StockRequest;
import ru.yandex.practicum.order.client.ProductClient;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.exception.OrderProcessingException;
import ru.yandex.practicum.order.exception.ProductServiceUnavailableException;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.order.dto.*;
import ru.yandex.practicum.order.entity.CustomerOrder;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.repository.CustomerOrderRepository;

@Service
public class OrderService {
    private static final Logger log = LoggerFactory.getLogger(OrderService.class);
    private final CustomerOrderRepository repository;
    private final ProductClient products;
    private final InventoryClient inventory;
    private final TransactionTemplate transaction;

    public OrderService(CustomerOrderRepository repository, ProductClient products,
                        InventoryClient inventory, PlatformTransactionManager manager) {
        this.repository = repository;
        this.products = products;
        this.inventory = inventory;
        this.transaction = new TransactionTemplate(manager);
    }

    public OrderDto create(CreateOrderRequest request) {
        var quantities = new LinkedHashMap<Long, Integer>();
        try {
            request.items().forEach(item -> quantities.merge(item.productId(), item.quantity(), Math::addExact));
        } catch (ArithmeticException overflow) {
            throw new OrderProcessingException("Слишком большое количество товара", overflow);
        }

        var catalog = new HashMap<Long, ProductClient.Product>();
        String statusDetails = null;
        for (Long id : quantities.keySet()) {
            try {
                catalog.put(id, findActiveProduct(id));
            } catch (ProductServiceUnavailableException failure) {
                statusDetails = "Требуется ручная проверка: данные каталога получены не полностью";
            }
        }
        var items = request.items().stream().map(item -> {
            var product = catalog.get(item.productId());
            if (product == null) {
                return new OrderItem(item.productId(), "Товар #" + item.productId() + " (ожидает проверки)",
                        item.quantity(), BigDecimal.ZERO);
            }
            return new OrderItem(item.productId(), product.name(), item.quantity(), product.price());
        }).toList();

        var reserved = new ArrayList<StockRequest>();
        try {
            if (statusDetails == null) {
                try {
                    for (var entry : quantities.entrySet()) {
                        var stock = new StockRequest(entry.getKey(), entry.getValue());
                        reserve(stock);
                        reserved.add(stock);
                    }
                } catch (InventoryServiceUnavailableException failure) {
                    compensate(reserved, failure);
                    reserved.clear();
                    statusDetails = "Требуется ручная проверка: склад не подтвердил резервирование";
                }
            }
            String orderStatus = statusDetails == null ? "CONFIRMED" : "PENDING_CONFIRMATION";
            var order = new CustomerOrder(request.customerName(), request.customerEmail(), items,
                    orderStatus, statusDetails);
            return transaction.execute(status -> toDto(repository.save(order)));
        } catch (RuntimeException failure) {
            compensate(reserved, failure);
            throw failure;
        }
    }

    private ProductClient.Product findActiveProduct(Long id) {
        ProductClient.Product product;
        try {
            product = products.get(id);
        } catch (FeignException failure) {
            String message = failure.status() == 404 ? "Товар не найден: " + id
                    : "Не удалось получить данные о товаре: " + id;
            throw new OrderProcessingException(message, failure);
        }
        if (product == null || !Boolean.TRUE.equals(product.active())) {
            throw new OrderProcessingException("Товар снят с продажи: " + id);
        }
        return product;
    }

    private void reserve(StockRequest stock) {
        try {
            var result = inventory.reserve(stock);
            if (result == null || !result.success()) {
                throw new OrderProcessingException("Не удалось зарезервировать товар: " + stock.productId());
            }
        } catch (FeignException failure) {
            String message = switch (failure.status()) {
                case 404 -> "Складская запись не найдена: ";
                case 409 -> "Недостаточно товара: ";
                default -> "Не удалось зарезервировать товар: ";
            };
            throw new OrderProcessingException(message + stock.productId(), failure);
        }
    }

    private void compensate(List<StockRequest> reserved, RuntimeException original) {
        for (var stock : reserved.reversed()) {
            try {
                var result = inventory.release(stock);
                if (result == null || !result.success()) {
                    throw new IllegalStateException("Склад не подтвердил снятие резерва");
                }
            } catch (RuntimeException failure) {
                original.addSuppressed(failure);
                log.error("Не удалось снять резерв товара {} в количестве {}",
                        stock.productId(), stock.quantity(), failure);
            }
        }
    }

    @Transactional(readOnly = true)
    public OrderDto get(Long id) {
        return toDto(repository.findById(id).orElseThrow(() -> new NotFoundException("Заказ не найден: " + id)));
    }

    @Transactional(readOnly = true)
    public List<OrderDto> list() {
        return repository.findAll().stream().map(OrderService::toDto).toList();
    }

    @Transactional(readOnly = true)
    public List<OrderDto> byEmail(String email) {
        return repository.findByCustomerEmailOrderById(email).stream().map(OrderService::toDto).toList();
    }

    private static OrderDto toDto(CustomerOrder order) {
        var items = order.getItems().stream().map(item -> new OrderItemDto(item.getId(), item.getProductId(),
                item.getProductName(), item.getQuantity(), item.getPrice())).toList();
        return new OrderDto(order.getId(), order.getCustomerName(), order.getCustomerEmail(),
                order.getStatus(), order.getTotalPrice(), order.getStatusDetails(), order.getCreatedAt(), items);
    }
}
