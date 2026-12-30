package ru.yandex.practicum.order.service;

import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.exception.OrderProcessingException;
import ru.yandex.practicum.order.exception.ProductServiceUnavailableException;
import ru.yandex.practicum.order.feign.InventoryClient;
import ru.yandex.practicum.order.feign.ProductClient;
import ru.yandex.practicum.order.feign.dto.ProductDto;
import ru.yandex.practicum.order.feign.dto.ReleaseRequest;
import ru.yandex.practicum.order.feign.dto.ReserveRequest;
import ru.yandex.practicum.order.feign.dto.ReserveResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderOrchestrationService {

    private final OrderService orderService;
    private final ProductClient productClient;
    private final InventoryClient inventoryClient;

    public OrderDto createOrder(CreateOrderRequest request) {
        Map<Long, Integer> quantities = sumQuantitiesByProduct(request.items());

        Map<Long, ProductDto> products = new HashMap<>();
        for (Long productId : quantities.keySet()) {
            switch (getActiveProduct(productId)) {
                case ServiceCallResult.Success<ProductDto> success -> products.put(productId, success.value());
                case ServiceCallResult.Failure<ProductDto> failure ->
                        throw new OrderProcessingException(failure.message());
                case ServiceCallResult.Degraded<ProductDto> degraded -> {
                    return orderService.createPendingOrder(request, new PendingOrderData(products, degraded.reason()));
                }
            }
        }

        List<ReserveRequest> reservations = new ArrayList<>();
        try {
            for (Map.Entry<Long, Integer> entry : quantities.entrySet()) {
                ReserveRequest reservation = new ReserveRequest(entry.getKey(), entry.getValue());
                switch (reserve(reservation)) {
                    case ServiceCallResult.Success<ReserveResponse> success -> reservations.add(reservation);
                    case ServiceCallResult.Failure<ReserveResponse> failure ->
                            throw new OrderProcessingException(failure.message());
                    case ServiceCallResult.Degraded<ReserveResponse> degraded -> {
                        return orderService.createPendingOrder(request,
                                new PendingOrderData(products, degraded.reason()));
                    }
                }
            }
            return orderService.createConfirmedOrder(request, products);
        } catch (RuntimeException e) {
            releaseReservations(reservations);
            throw e;
        }
    }

    private Map<Long, Integer> sumQuantitiesByProduct(List<OrderItemRequest> items) {
        Map<Long, Integer> quantities = new LinkedHashMap<>();
        items.forEach(item -> quantities.merge(item.productId(), item.quantity(), Integer::sum));
        return quantities;
    }

    private ServiceCallResult<ProductDto> getActiveProduct(Long productId) {
        ProductDto product;
        try {
            product = productClient.getProductById(productId);
        } catch (ProductServiceUnavailableException e) {
            return new ServiceCallResult.Degraded<>(
                    "Каталог товаров временно недоступен: данные товара с id=%d не подтверждены."
                            .formatted(productId));
        } catch (FeignException e) {
            return new ServiceCallResult.Failure<>(productFailureMessage(e, productId));
        }
        if (!Boolean.TRUE.equals(product.active())) {
            return new ServiceCallResult.Failure<>("Товар с id=%d снят с продажи".formatted(productId));
        }
        return new ServiceCallResult.Success<>(product);
    }

    private ServiceCallResult<ReserveResponse> reserve(ReserveRequest reservation) {
        ReserveResponse response;
        try {
            response = inventoryClient.reserveStock(reservation);
        } catch (InventoryServiceUnavailableException e) {
            return new ServiceCallResult.Degraded<>(
                    "Склад временно недоступен: резерв товара с id=%d не подтверждён."
                            .formatted(reservation.productId()));
        } catch (FeignException e) {
            return new ServiceCallResult.Failure<>(inventoryFailureMessage(e, reservation.productId()));
        }
        if (!response.success()) {
            return new ServiceCallResult.Failure<>(
                    "Недостаточно товара с id=%d на складе".formatted(reservation.productId()));
        }
        return new ServiceCallResult.Success<>(response);
    }

    private void releaseReservations(List<ReserveRequest> reservations) {
        reservations.forEach(reservation -> {
            try {
                inventoryClient.releaseStock(new ReleaseRequest(reservation.productId(), reservation.quantity()));
                log.info("Снят резерв товара id={} в количестве {}", reservation.productId(), reservation.quantity());
            } catch (RuntimeException e) {
                log.error("Не удалось снять резерв товара id={} в количестве {}: резерв требует ручной проверки",
                        reservation.productId(), reservation.quantity(), e);
            }
        });
    }

    private String productFailureMessage(FeignException e, Long productId) {
        if (e.status() == HttpStatus.NOT_FOUND.value()) {
            return "Товар с id=%d не найден".formatted(productId);
        }
        log.warn("Ошибка при получении товара id={} из product-service: {}", productId, e.getMessage());
        return "Не удалось получить данные товара с id=%d".formatted(productId);
    }

    private String inventoryFailureMessage(FeignException e, Long productId) {
        if (e.status() == HttpStatus.NOT_FOUND.value()) {
            return "Складская запись для товара с id=%d не найдена".formatted(productId);
        }
        if (e.status() == HttpStatus.CONFLICT.value()) {
            return "Недостаточно товара с id=%d на складе".formatted(productId);
        }
        log.warn("Ошибка при резервировании товара id={} в inventory-service: {}", productId, e.getMessage());
        return "Не удалось зарезервировать товар с id=%d".formatted(productId);
    }
}