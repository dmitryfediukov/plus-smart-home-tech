package ru.yandex.practicum.order.service;

import java.util.List;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.order.dto.*;
import ru.yandex.practicum.order.entity.CustomerOrder;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.repository.CustomerOrderRepository;

@Service
@Transactional(readOnly = true)
public class OrderService {
    private final CustomerOrderRepository repository;

    public OrderService(CustomerOrderRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public OrderDto create(CreateOrderRequest request) {
        var items = request.items().stream().map(item ->
                new OrderItem(item.productId(), item.productName(), item.quantity(), item.price())).toList();
        return toDto(repository.save(new CustomerOrder(request.customerName(), request.customerEmail(), items)));
    }

    public OrderDto get(Long id) {
        return toDto(repository.findById(id).orElseThrow(() -> new NotFoundException("Заказ не найден: " + id)));
    }

    public List<OrderDto> list() {
        return repository.findAll().stream().map(OrderService::toDto).toList();
    }

    public List<OrderDto> byEmail(String email) {
        return repository.findByCustomerEmailOrderById(email).stream().map(OrderService::toDto).toList();
    }

    private static OrderDto toDto(CustomerOrder order) {
        var items = order.getItems().stream().map(item -> new OrderItemDto(item.getId(), item.getProductId(),
                item.getProductName(), item.getQuantity(), item.getPrice())).toList();
        return new OrderDto(order.getId(), order.getCustomerName(), order.getCustomerEmail(),
                order.getStatus(), order.getTotalPrice(), null, order.getCreatedAt(), items);
    }
}
