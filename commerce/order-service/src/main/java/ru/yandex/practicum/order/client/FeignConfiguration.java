package ru.yandex.practicum.order.client;

import feign.RequestInterceptor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class FeignConfiguration {
    @Bean
    RequestInterceptor sourceServiceHeader() {
        return request -> request.header("X-Source-Service", "order-service");
    }
}
