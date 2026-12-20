package ru.yandex.practicum.order.service;

import ru.yandex.practicum.order.feign.dto.ProductDto;

import java.util.Map;

public record PendingOrderData(
        Map<Long, ProductDto> products,
        String reason
) {
}