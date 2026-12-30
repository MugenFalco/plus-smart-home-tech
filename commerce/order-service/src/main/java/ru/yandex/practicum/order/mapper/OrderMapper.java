package ru.yandex.practicum.order.mapper;

import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.feign.dto.ProductDto;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;

public final class OrderMapper {

    private OrderMapper() {
    }

    public static Order toOrder(CreateOrderRequest request, Map<Long, ProductDto> products) {
        Order order = new Order();
        order.setCustomerName(request.customerName());
        order.setCustomerEmail(request.customerEmail());
        order.setCreatedAt(LocalDateTime.now());
        request.items().forEach(itemRequest ->
                order.addItem(toOrderItem(itemRequest, products.get(itemRequest.productId()))));
        return order;
    }

    public static OrderDto toOrderDto(Order order) {
        return new OrderDto(
                order.getId(),
                order.getCustomerName(),
                order.getCustomerEmail(),
                order.getStatus().name(),
                order.getTotalPrice(),
                order.getStatusDetails(),
                order.getCreatedAt(),
                order.getItems().stream()
                        .map(OrderMapper::toOrderItemDto)
                        .toList()
        );
    }

    private static OrderItem toOrderItem(OrderItemRequest request, ProductDto product) {
        OrderItem item = new OrderItem();
        item.setProductId(request.productId());
        item.setQuantity(request.quantity());
        if (product == null) {
            item.setProductName("Товар #" + request.productId() + " (ожидает проверки)");
            item.setPrice(BigDecimal.ZERO);
        } else {
            item.setProductName(product.name());
            item.setPrice(product.price());
        }
        return item;
    }

    private static OrderItemDto toOrderItemDto(OrderItem item) {
        return new OrderItemDto(
                item.getId(),
                item.getProductId(),
                item.getProductName(),
                item.getQuantity(),
                item.getPrice()
        );
    }
}