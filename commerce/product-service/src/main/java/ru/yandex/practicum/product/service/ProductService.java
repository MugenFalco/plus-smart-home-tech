package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.CreateProductRequest;
import ru.yandex.practicum.product.dto.ProductDto;
import ru.yandex.practicum.product.dto.UpdateProductRequest;
import ru.yandex.practicum.product.entity.Category;
import ru.yandex.practicum.product.entity.Product;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.mapper.ProductMapper;
import ru.yandex.practicum.product.repository.ProductRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class ProductService {

    private final ProductRepository productRepository;
    private final CategoryService categoryService;

    public List<ProductDto> getActiveProducts() {
        return toProductDtos(productRepository.findAllByActiveTrueOrderById());
    }

    public ProductDto getProduct(Long id) {
        return ProductMapper.toProductDto(findProduct(id));
    }

    public List<ProductDto> getProductsByCategory(Long categoryId) {
        categoryService.checkCategoryExists(categoryId);
        return toProductDtos(productRepository.findAllByCategoryIdAndActiveTrueOrderById(categoryId));
    }

    public List<ProductDto> searchProducts(String query) {
        return toProductDtos(productRepository.findAllByNameContainingIgnoreCaseAndActiveTrueOrderById(query));
    }

    @Transactional
    public ProductDto createProduct(CreateProductRequest request) {
        Category category = request.categoryId() == null
                ? null
                : categoryService.findCategory(request.categoryId());
        Product product = productRepository.save(ProductMapper.toProduct(request, category));
        return ProductMapper.toProductDto(product);
    }

    @Transactional
    public ProductDto updateProduct(Long id, UpdateProductRequest request) {
        Product product = findProduct(id);
        if (request.categoryId() != null) {
            product.setCategory(categoryService.findCategory(request.categoryId()));
        }
        ProductMapper.updateProduct(product, request);
        return ProductMapper.toProductDto(product);
    }

    private Product findProduct(Long id) {
        return productRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Товар с id=" + id + " не найден"));
    }

    private List<ProductDto> toProductDtos(List<Product> products) {
        return products.stream()
                .map(ProductMapper::toProductDto)
                .toList();
    }
}