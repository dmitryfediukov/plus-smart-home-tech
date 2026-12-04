package ru.yandex.practicum.order.client;

import feign.FeignException.FeignClientException;
import feign.RequestInterceptor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class FeignConfiguration {
    static void checkBusinessError(Throwable cause) {
        if (cause instanceof FeignClientException rejection) {
            throw rejection;
        }
    }

    @Bean
    RequestInterceptor sourceServiceHeader() {
        return request -> request.header("X-Source-Service", "order-service");
    }
}
