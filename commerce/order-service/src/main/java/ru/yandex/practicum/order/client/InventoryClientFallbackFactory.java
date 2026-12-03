package ru.yandex.practicum.order.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;

import static ru.yandex.practicum.order.client.FeignConfiguration.checkBusinessError;

@Component
public class InventoryClientFallbackFactory implements FallbackFactory<InventoryClient> {
    private static final Logger log = LoggerFactory.getLogger(InventoryClientFallbackFactory.class);

    @Override
    public InventoryClient create(Throwable cause) {
        return new InventoryClient() {
            @Override
            public Result reserve(StockRequest request) {
                throw unavailable("резервирование", request, cause);
            }

            @Override
            public Result release(StockRequest request) {
                throw unavailable("снятие резерва", request, cause);
            }
        };
    }

    private InventoryServiceUnavailableException unavailable(String operation, InventoryClient.StockRequest request,
                                                              Throwable cause) {
        checkBusinessError(cause);
        log.warn("inventory-service: операция «{}» для товара {} завершилась технической ошибкой",
                operation, request.productId(), cause);
        return new InventoryServiceUnavailableException(request.productId(), cause);
    }
}
