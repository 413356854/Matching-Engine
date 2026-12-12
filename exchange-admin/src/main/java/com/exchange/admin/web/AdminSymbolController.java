package com.exchange.admin.web;

import com.exchange.admin.service.SymbolService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin/symbols")
public class AdminSymbolController {

    private final SymbolService symbolService;

    public AdminSymbolController(SymbolService symbolService) {
        this.symbolService = symbolService;
    }

    @GetMapping
    public AdminDtos.PageResponse<AdminDtos.SymbolView> list(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return symbolService.list(page, size);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AdminDtos.SymbolView create(@Valid @RequestBody AdminDtos.CreateSymbolRequest request) {
        return symbolService.create(request);
    }
}