package com.marketdata.api.model;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

public record ArbitrageSignal(
        String symbol,
        BigDecimal price,
        BigDecimal previousClose,
        BigDecimal changePercent,
        OffsetDateTime eventTime
) {
}
