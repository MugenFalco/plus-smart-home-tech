package ru.yandex.practicum.order.feign;

import feign.FeignException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.feign.dto.ReleaseRequest;
import ru.yandex.practicum.order.feign.dto.ReserveRequest;
import ru.yandex.practicum.order.feign.dto.ReserveResponse;

@Slf4j
@Component
public class InventoryClientFallbackFactory implements FallbackFactory<InventoryClient> {

    @Override
    public InventoryClient create(Throwable cause) {
        return new InventoryClient() {

            @Override
            public ReserveResponse reserveStock(ReserveRequest request) {
                throw toUnavailable("резервировании", request.productId(), cause);
            }

            @Override
            public ReserveResponse releaseStock(ReleaseRequest request) {
                throw toUnavailable("снятии резерва", request.productId(), cause);
            }
        };
    }

    private RuntimeException toUnavailable(String operation, Long productId, Throwable cause) {
        if (cause instanceof FeignException.FeignClientException businessError) {
            return businessError;
        }
        log.warn("inventory-service недоступен при {} товара id={}: {}", operation, productId, cause.toString());
        return new InventoryServiceUnavailableException(productId, cause);
    }
}