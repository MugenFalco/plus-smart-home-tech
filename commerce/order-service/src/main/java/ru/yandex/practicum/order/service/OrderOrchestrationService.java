package ru.yandex.practicum.order.service;

import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.exception.OrderProcessingException;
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
        quantities.keySet().forEach(productId -> products.put(productId, getActiveProduct(productId)));

        List<ReserveRequest> reservations = new ArrayList<>();
        try {
            quantities.forEach((productId, quantity) -> {
                ReserveRequest reservation = new ReserveRequest(productId, quantity);
                reserve(reservation);
                reservations.add(reservation);
            });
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

    private ProductDto getActiveProduct(Long productId) {
        ProductDto product;
        try {
            product = productClient.getProductById(productId);
        } catch (FeignException e) {
            throw mapProductException(e, productId);
        }
        if (!Boolean.TRUE.equals(product.active())) {
            throw new OrderProcessingException("Товар с id=%d снят с продажи".formatted(productId));
        }
        return product;
    }

    private void reserve(ReserveRequest reservation) {
        ReserveResponse response;
        try {
            response = inventoryClient.reserveStock(reservation);
        } catch (FeignException e) {
            throw mapInventoryException(e, reservation.productId());
        }
        if (!response.success()) {
            throw new OrderProcessingException(
                    "Недостаточно товара с id=%d на складе".formatted(reservation.productId()));
        }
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

    private OrderProcessingException mapProductException(FeignException e, Long productId) {
        if (e.status() == HttpStatus.NOT_FOUND.value()) {
            return new OrderProcessingException("Товар с id=%d не найден".formatted(productId));
        }
        log.warn("Ошибка при получении товара id={} из product-service: {}", productId, e.getMessage());
        return new OrderProcessingException(
                "Не удалось получить данные товара с id=%d, попробуйте позже".formatted(productId));
    }

    private OrderProcessingException mapInventoryException(FeignException e, Long productId) {
        if (e.status() == HttpStatus.NOT_FOUND.value()) {
            return new OrderProcessingException(
                    "Складская запись для товара с id=%d не найдена".formatted(productId));
        }
        if (e.status() == HttpStatus.CONFLICT.value()) {
            return new OrderProcessingException("Недостаточно товара с id=%d на складе".formatted(productId));
        }
        log.warn("Ошибка при резервировании товара id={} в inventory-service: {}", productId, e.getMessage());
        return new OrderProcessingException(
                "Не удалось зарезервировать товар с id=%d, попробуйте позже".formatted(productId));
    }
}