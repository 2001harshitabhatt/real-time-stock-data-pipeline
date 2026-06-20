package com.marketdata.api.controller;

import com.marketdata.api.model.ArbitrageSignal;
import com.marketdata.api.model.StockPrice;
import com.marketdata.api.repository.MarketDataRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class MarketDataController {

    private final MarketDataRepository repository;

    public MarketDataController(MarketDataRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of(
                "status", "UP",
                "time", OffsetDateTime.now()
        );
    }

    @GetMapping("/stocks/latest")
    public List<StockPrice> latestPrices() {
        return repository.latestPrices();
    }

    @GetMapping("/stocks/{symbol}/history")
    public List<StockPrice> history(
            @PathVariable String symbol,
            @RequestParam(defaultValue = "50") int limit
    ) {
        int boundedLimit = Math.max(1, Math.min(limit, 500));
        return repository.history(symbol, boundedLimit);
    }

    @GetMapping("/arbitrage/signals")
    public List<ArbitrageSignal> arbitrageSignals() {
        return repository.arbitrageSignals();
    }
}
