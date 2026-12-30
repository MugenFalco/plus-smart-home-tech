package ru.yandex.practicum.inventory.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.inventory.dto.InventoryDto;
import ru.yandex.practicum.inventory.dto.ReleaseRequest;
import ru.yandex.practicum.inventory.dto.ReserveRequest;
import ru.yandex.practicum.inventory.dto.ReserveResponse;
import ru.yandex.practicum.inventory.dto.UpdateInventoryRequest;
import ru.yandex.practicum.inventory.service.InventoryService;

import java.util.List;

@RestController
@RequestMapping("/api/inventory")
@RequiredArgsConstructor
public class InventoryController {

    private final InventoryService inventoryService;

    @GetMapping
    public List<InventoryDto> getInventory() {
        return inventoryService.getInventory();
    }

    @GetMapping("/{productId}")
    public InventoryDto getInventoryByProductId(@PathVariable Long productId) {
        return inventoryService.getInventoryByProductId(productId);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public InventoryDto createInventory(@RequestBody @Valid UpdateInventoryRequest request) {
        return inventoryService.createInventory(request);
    }

    @PutMapping
    public InventoryDto updateInventory(@RequestBody @Valid UpdateInventoryRequest request) {
        return inventoryService.updateInventory(request);
    }

    @PostMapping("/reserve")
    public ReserveResponse reserve(@RequestBody @Valid ReserveRequest request) {
        return inventoryService.reserve(request);
    }

    @PostMapping("/release")
    public ReserveResponse release(@RequestBody @Valid ReleaseRequest request) {
        return inventoryService.release(request);
    }
}