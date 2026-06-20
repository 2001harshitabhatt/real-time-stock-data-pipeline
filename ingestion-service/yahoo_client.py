from datetime import datetime, timezone
from uuid import uuid4

import yfinance as yf

from config import EVENT_SOURCE


class YahooFinanceClient:

    def fetch_stock(self, symbol: str):

        ticker = yf.Ticker(symbol)

        info = ticker.fast_info

        event = {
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

        if event["price"] is None:
            raise ValueError(f"No last price returned for {symbol}")

        return event

    @staticmethod
    def _number(value):
        if value is None:
            return None
        return float(value)

    @staticmethod
    def _integer(value):
        if value is None:
            return None
        return int(value)
