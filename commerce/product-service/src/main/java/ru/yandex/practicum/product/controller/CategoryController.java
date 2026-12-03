package ru.yandex.practicum.product.controller;

import java.util.List;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import ru.yandex.practicum.product.dto.*;
import ru.yandex.practicum.product.service.CatalogService;

@RestController
@RequestMapping("/api/categories")
public class CategoryController {
    private final CatalogService service;

    public CategoryController(CatalogService service) {
        this.service = service;
    }

    @GetMapping
    public List<CategoryDto> list() {
        return service.categories();
    }

    @GetMapping("/{id}")
    public CategoryDto get(@PathVariable Long id) {
        return service.category(id);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public CategoryDto create(@Valid @RequestBody CreateCategoryRequest request) {
        return service.createCategory(request);
    }
}
