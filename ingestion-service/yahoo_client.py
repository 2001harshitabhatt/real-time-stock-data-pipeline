# ingestion-service/yahoo_client.py
from datetime import datetime, timezone
from uuid import uuid4
import logging
from typing import Optional, Dict, Any

import yfinance as yf
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from config import EVENT_SOURCE

logger = logging.getLogger(__name__)


class StockDataValidator:
    """Validate stock data quality before ingestion."""
    
    @staticmethod
    def validate_price(price: float) -> bool:
        """Check if price is within realistic bounds."""
        if price is None:
            return False
        # Stocks can't be free or negative, and can't exceed $10,000
        return 0.01 <= price <= 10000.0
    
    @staticmethod
    def validate_volume(volume: int) -> bool:
        """Check if volume is non-negative."""
        if volume is None:
            return False
        return volume >= 0
    
    @staticmethod
    def validate_symbol(symbol: str) -> bool:
        """Check if symbol is valid format."""
        if not symbol:
            return False
        # Stock symbols: 1-5 uppercase letters (with occasional dots)
        import re
        return bool(re.match(r'^[A-Z\.]{1,5}$', symbol))
    
    @classmethod
    def validate_event(cls, event: Dict[str, Any]) -> tuple[bool, list[str]]:
        """
        Validate entire event, return (is_valid, errors_list).
        """
        errors = []
        
        # Check all required fields
        required_fields = ['symbol', 'price', 'volume', 'eventTime']
        for field in required_fields:
            if field not in event or event[field] is None:
                errors.append(f"Missing or null field: {field}")
        
        if errors:
            return False, errors
        
        # Validate each field
        if not cls.validate_symbol(event['symbol']):
            errors.append(f"Invalid symbol: {event['symbol']}")
        
        if not cls.validate_price(event['price']):
            errors.append(f"Invalid price: {event['price']}")
        
        if not cls.validate_volume(event['volume']):
            errors.append(f"Invalid volume: {event['volume']}")
        
        return len(errors) == 0, errors


class YahooFinanceClient:
    
    def __init__(self):
        self.validator = StockDataValidator()
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((ConnectionError, TimeoutError, ValueError))
    )
    def fetch_stock(self, symbol: str) -> Optional[Dict[str, Any]]:
        """
        Fetch stock data for a symbol with retry logic.
        
        Args:
            symbol: Stock symbol (e.g., 'AAPL')
            
        Returns:
            Validated event dict or None if fetch fails
        """
        try:
            ticker = yf.Ticker(symbol)
            info = ticker.fast_info
            
            # Validate data exists
            if info is None or info.get("lastPrice") is None:
                logger.warning(f"No data returned for {symbol}")
                return None
            
            # Build event
            event = self._build_event(info, symbol)
            
            # Validate event
            is_valid, errors = self.validator.validate_event(event)
            
            if not is_valid:
                logger.warning(
                    f"Validation failed for {symbol}: {', '.join(errors)}"
                )
                return None
            
            return event
            
        except Exception as e:
            logger.error(f"Failed to fetch {symbol}: {e}")
            return None  # Don't crash the entire pipeline
    
    def _build_event(self, info: Dict[str, Any], symbol: str) -> Dict[str, Any]:
        """Build normalized event from Yahoo Finance data."""
        return {
            "eventId": str(uuid4()),
            "symbol": symbol,
            "price": self._number(info.get("lastPrice")),
            "dayHigh": self._number(info.get("dayHigh")),
            "dayLow": self._number(info.get("dayLow")),
            "open": self._number(info.get("open")),
            "previousClose": self._number(info.get("previousClose")),
            "volume": self._integer(info.get("lastVolume")),
            "currency": info.get("currency"),
            "exchange": info.get("exchange"),
            "source": EVENT_SOURCE,
            "eventTime": datetime.now(timezone.utc).isoformat(),
        }
    
    @staticmethod
    def _number(value):
        if value is None:
            return None
        try:
            return float(value)
        except (ValueError, TypeError):
            return None
    
    @staticmethod
    def _integer(value):
        if value is None:
            return None
        try:
            return int(value)
        except (ValueError, TypeError):
            return None