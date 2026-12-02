package com.example.UrlMonitor.incident;

import org.springframework.data.domain.Page;

import java.util.List;

/**
 * Stable JSON pagination wrapper for incident and check-result list endpoints.
 */
public record PagedResponse<T>(
        List<T> items,
        int page,
        int size,
        long totalElements,
        int totalPages,
        boolean hasNext
) {
    public PagedResponse {
        items = items == null ? List.of() : List.copyOf(items);
    }

    public static <T> PagedResponse<T> from(Page<T> springPage) {
        return new PagedResponse<>(
                springPage.getContent(),
                springPage.getNumber(),
                springPage.getSize(),
                springPage.getTotalElements(),
                springPage.getTotalPages(),
                springPage.hasNext()
        );
    }
}
