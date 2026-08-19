package com.marketdata.api.repository;

import com.marketdata.api.model.ArbitrageSignal;
import com.marketdata.api.model.StockPrice;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;

@Repository
public class MarketDataRepository {

    private final JdbcTemplate jdbcTemplate;

    public MarketDataRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public List<StockPrice> latestPrices() {
        return jdbcTemplate.query(
                """
                SELECT symbol, price, day_high, day_low, open_price, previous_close,
                       volume, currency, exchange, source, event_time, ingested_at
                FROM latest_stock_prices
                ORDER BY symbol
                """,
                this::mapStockPrice
        );
    }

    public List<StockPrice> history(String symbol, int limit) {
        return jdbcTemplate.query(
                """
                SELECT symbol, price, day_high, day_low, open_price, previous_close,
                       volume, currency, exchange, source, event_time, ingested_at
                FROM stock_price_events
                WHERE symbol = ?
                ORDER BY event_time DESC
                LIMIT ?
                """,
                this::mapStockPrice,
                symbol.toUpperCase(),
                limit
        );
    }

    public List<ArbitrageSignal> arbitrageSignals() {
        return jdbcTemplate.query(
                """
                SELECT (symbol_a || '/' || symbol_b) AS symbol,
                       spread AS price,
                       price_a AS previous_close,
                       relative_strength AS change_percent,
                       signal_time AS event_time
                FROM arbitrage_signals
                WHERE relative_strength IS NOT NULL
                ORDER BY ABS(relative_strength) DESC, symbol_a
                """,
                this::mapArbitrageSignal
        );
    }

    private StockPrice mapStockPrice(ResultSet rs, int rowNum) throws SQLException {
        return new StockPrice(
                rs.getString("symbol"),
                rs.getBigDecimal("price"),
                rs.getBigDecimal("day_high"),
                rs.getBigDecimal("day_low"),
                rs.getBigDecimal("open_price"),
                rs.getBigDecimal("previous_close"),
                rs.getObject("volume", Long.class),
                rs.getString("currency"),
                rs.getString("exchange"),
                rs.getString("source"),
                rs.getObject("event_time", OffsetDateTime.class),
                rs.getObject("ingested_at", OffsetDateTime.class)
        );
    }

    private ArbitrageSignal mapArbitrageSignal(ResultSet rs, int rowNum) throws SQLException {
        return new ArbitrageSignal(
                rs.getString("symbol"),
                rs.getBigDecimal("price"),
                rs.getBigDecimal("previous_close"),
                rs.getBigDecimal("change_percent"),
                rs.getObject("event_time", OffsetDateTime.class)
        );
    }
}
