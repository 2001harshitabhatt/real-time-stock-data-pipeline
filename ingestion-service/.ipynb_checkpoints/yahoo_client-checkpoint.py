from datetime import datetime

import yfinance as yf


class YahooFinanceClient:

    def fetch_stock(self, symbol: str):

        ticker = yf.Ticker(symbol)

        info = ticker.fast_info

        return {
            "symbol": symbol,
            "price": info.get("lastPrice"),
            "dayHigh": info.get("dayHigh"),
            "dayLow": info.get("dayLow"),
            "open": info.get("open"),
            "previousClose": info.get("previousClose"),
            "volume": info.get("lastVolume"),
            "currency": info.get("currency"),
            "exchange": info.get("exchange"),
            "timestamp": datetime.utcnow().isoformat(),
        }