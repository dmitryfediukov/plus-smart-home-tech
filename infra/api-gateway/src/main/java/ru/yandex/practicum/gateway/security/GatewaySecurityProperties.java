package ru.yandex.practicum.gateway.security;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("app.security")
public record GatewaySecurityProperties(List<Account> users) {
    public record Account(String username, String password, List<String> roles) {
    }
}
