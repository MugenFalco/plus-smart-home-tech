package ru.yandex.practicum.inventory.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.dto.ReleaseRequest;
import ru.yandex.practicum.inventory.dto.ReserveRequest;
import ru.yandex.practicum.inventory.dto.ReserveResponse;
import ru.yandex.practicum.inventory.dto.UpdateInventoryRequest;
import ru.yandex.practicum.inventory.entity.InventoryItem;
import ru.yandex.practicum.inventory.exception.AlreadyExistsException;
import ru.yandex.practicum.inventory.exception.InsufficientStockException;
import ru.yandex.practicum.inventory.exception.NotFoundException;
import ru.yandex.practicum.inventory.mapper.InventoryMapper;
import ru.yandex.practicum.inventory.repository.InventoryRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class InventoryService {

    private final InventoryRepository inventoryRepository;

    public List<InventoryDto> getInventory() {
        return inventoryRepository.findAllByOrderById().stream()
                .map(InventoryMapper::toInventoryDto)
                .toList();
    }

    public InventoryDto getInventoryByProductId(Long productId) {
        return InventoryMapper.toInventoryDto(findByProductId(productId));
    }

    @Transactional
    public InventoryDto createInventory(UpdateInventoryRequest request) {
        if (inventoryRepository.existsByProductId(request.productId())) {
            throw new AlreadyExistsException(
                    "Складская запись для товара с id=" + request.productId() + " уже существует");
        }
        InventoryItem item = inventoryRepository.save(InventoryMapper.toInventoryItem(request));
        return InventoryMapper.toInventoryDto(item);
    }

    @Transactional
    public InventoryDto updateInventory(UpdateInventoryRequest request) {
        InventoryItem item = findByProductId(request.productId());
        if (request.quantity() < item.getReservedQuantity()) {
            throw new IllegalArgumentException("Количество товара с id=" + request.productId()
                    + " не может быть меньше зарезервированного: " + item.getReservedQuantity());
        }
        item.setQuantity(request.quantity());
        return InventoryMapper.toInventoryDto(inventoryRepository.saveAndFlush(item));
    }

    @Transactional
    public ReserveResponse reserve(ReserveRequest request) {
        InventoryItem item = findByProductId(request.productId());
        int available = item.getQuantity() - item.getReservedQuantity();
        if (request.quantity() > available) {
            throw new InsufficientStockException("Недостаточно товара с id=" + request.productId()
                    + ": запрошено " + request.quantity() + ", доступно " + available);
        }
        item.setReservedQuantity(item.getReservedQuantity() + request.quantity());
        return InventoryMapper.toReserveResponse(inventoryRepository.saveAndFlush(item));
    }

    @Transactional
    public ReserveResponse release(ReleaseRequest request) {
        InventoryItem item = findByProductId(request.productId());
        if (request.quantity() > item.getReservedQuantity()) {
            throw new IllegalArgumentException("Нельзя снять резерв товара с id=" + request.productId()
                    + ": запрошено " + request.quantity() + ", зарезервировано " + item.getReservedQuantity());
        }
        item.setReservedQuantity(item.getReservedQuantity() - request.quantity());
        return InventoryMapper.toReleaseResponse(inventoryRepository.saveAndFlush(item));
    }

    private InventoryItem findByProductId(Long productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NotFoundException("Складская запись для товара с id=" + productId
                        + " не найдена"));
    }
}