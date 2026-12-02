package ru.yandex.practicum.product.controller;

import java.util.List;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import ru.yandex.practicum.product.dto.*;
import ru.yandex.practicum.product.service.CatalogService;

@RestController
@RequestMapping("/api/products")
public class ProductController {
    private final CatalogService service;

    public ProductController(CatalogService service) {
        this.service = service;
    }

    @GetMapping
    public List<ProductDto> list() {
        return service.products();
    }

    @GetMapping("/{id}")
    public ProductDto get(@PathVariable Long id) {
        return service.product(id);
    }

    @GetMapping("/category/{categoryId}")
    public List<ProductDto> byCategory(@PathVariable Long categoryId) {
        return service.byCategory(categoryId);
    }

    @GetMapping("/search")
    public List<ProductDto> search(@RequestParam String query) {
        return service.search(query);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ProductDto create(@Valid @RequestBody CreateProductRequest request) {
        return service.createProduct(request);
    }

    @PatchMapping("/{id}")
    public ProductDto update(@PathVariable Long id, @Valid @RequestBody UpdateProductRequest request) {
        return service.updateProduct(id, request);
    }
}
