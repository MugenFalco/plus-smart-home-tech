package ru.yandex.practicum.product.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.product.dto.CategoryDto;
import ru.yandex.practicum.product.dto.CreateCategoryRequest;
import ru.yandex.practicum.product.entity.Category;
import ru.yandex.practicum.product.exception.NotFoundException;
import ru.yandex.practicum.product.mapper.CategoryMapper;
import ru.yandex.practicum.product.repository.CategoryRepository;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class CategoryService {

    private final CategoryRepository categoryRepository;

    public List<CategoryDto> getCategories() {
        return categoryRepository.findAllByOrderById().stream()
                .map(CategoryMapper::toCategoryDto)
                .toList();
    }

    public CategoryDto getCategory(Long id) {
        return CategoryMapper.toCategoryDto(findCategory(id));
    }

    @Transactional
    public CategoryDto createCategory(CreateCategoryRequest request) {
        Category category = categoryRepository.save(CategoryMapper.toCategory(request));
        return CategoryMapper.toCategoryDto(category);
    }

    public Category findCategory(Long id) {
        return categoryRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Категория с id=" + id + " не найдена"));
    }

    public void checkCategoryExists(Long id) {
        if (!categoryRepository.existsById(id)) {
            throw new NotFoundException("Категория с id=" + id + " не найдена");
        }
    }
}