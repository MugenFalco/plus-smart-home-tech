package ru.yandex.practicum.inventory.mapper;

import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.dto.ReserveResponse;
import ru.yandex.practicum.inventory.dto.UpdateInventoryRequest;
import ru.yandex.practicum.inventory.entity.InventoryItem;

public final class InventoryMapper {

    private InventoryMapper() {
    }

    public static InventoryItem toInventoryItem(UpdateInventoryRequest request) {
        InventoryItem item = new InventoryItem();
        item.setProductId(request.productId());
        item.setQuantity(request.quantity());
        item.setReservedQuantity(0);
        return item;
    }

    public static InventoryDto toInventoryDto(InventoryItem item) {
        return new InventoryDto(
                item.getId(),
                item.getProductId(),
                item.getQuantity(),
                item.getReservedQuantity(),
                availableQuantity(item)
        );
    }

    public static ReserveResponse toReserveResponse(InventoryItem item) {
        return new ReserveResponse(
                true,
                availableQuantity(item),
                "Товар с id=" + item.getProductId() + " успешно зарезервирован"
        );
    }

    public static ReserveResponse toReleaseResponse(InventoryItem item) {
        return new ReserveResponse(
                true,
                availableQuantity(item),
                "Резерв товара с id=" + item.getProductId() + " успешно снят"
        );
    }

    private static int availableQuantity(InventoryItem item) {
        return item.getQuantity() - item.getReservedQuantity();
    }
}