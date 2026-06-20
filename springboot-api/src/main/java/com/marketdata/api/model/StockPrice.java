package com.marketdata.api.model;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

public record StockPrice(
        String symbol,
        BigDecimal price,
        BigDecimal dayHigh,
        BigDecimal dayLow,
        BigDecimal openPrice,
        BigDecimal previousClose,
        Long volume,
        String currency,
        String exchange,
        String source,
        OffsetDateTime eventTime,
        OffsetDateTime ingestedAt
) {
}
