package ru.yandex.practicum.order.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.entity.OrderStatus;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.feign.dto.ProductDto;
import ru.yandex.practicum.order.mapper.OrderMapper;
import ru.yandex.practicum.order.repository.OrderRepository;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class OrderService {

    private final OrderRepository orderRepository;

    @Transactional
    public OrderDto createConfirmedOrder(CreateOrderRequest request, Map<Long, ProductDto> products) {
        Order order = OrderMapper.toOrder(request, products);
        order.setStatus(OrderStatus.CONFIRMED);
        order.setTotalPrice(calculateTotalPrice(order.getItems()));
        return OrderMapper.toOrderDto(orderRepository.save(order));
    }

    @Transactional
    public OrderDto createPendingOrder(CreateOrderRequest request, PendingOrderData data) {
        Order order = OrderMapper.toOrder(request, data.products());
        order.setStatus(OrderStatus.PENDING_CONFIRMATION);
        order.setStatusDetails(data.reason() + " Заказ требует ручной проверки.");
        order.setTotalPrice(calculateTotalPrice(order.getItems()));
        return OrderMapper.toOrderDto(orderRepository.save(order));
    }

    public OrderDto getOrder(Long id) {
        return orderRepository.findById(id)
                .map(OrderMapper::toOrderDto)
                .orElseThrow(() -> new NotFoundException("Заказ с id=" + id + " не найден"));
    }

    public List<OrderDto> getOrders() {
        return toOrderDtos(orderRepository.findAllByOrderById());
    }

    public List<OrderDto> getOrdersByEmail(String email) {
        return toOrderDtos(orderRepository.findAllByCustomerEmailOrderById(email));
    }

    private BigDecimal calculateTotalPrice(List<OrderItem> items) {
        return items.stream()
                .map(item -> item.getPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    private List<OrderDto> toOrderDtos(List<Order> orders) {
        return orders.stream()
                .map(OrderMapper::toOrderDto)
                .toList();
    }
}