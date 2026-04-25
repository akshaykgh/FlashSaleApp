package com.flashsale.gateway.api;

import java.math.BigDecimal;

public record OrderRequestDto(
        String userId,
        String productId,
        int quantity,
        BigDecimal amount,
        String ipAddress,
        String userAgent,
        Boolean suspectedBot
) {
}
