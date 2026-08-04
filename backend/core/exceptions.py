"""
Trading-AI Custom Exceptions

This module defines all custom exceptions used throughout the project.
"""


class TradingAIError(Exception):
    """Base exception for all Trading-AI errors."""

    pass


class ConfigurationError(TradingAIError):
    """Raised when configuration is invalid."""

    pass


class ConnectionError(TradingAIError):
    """Raised when a connection to an external service fails."""

    pass


class BinanceAPIError(ConnectionError):
    """Raised when Binance API returns an error."""

    pass


class InvalidSymbolError(TradingAIError):
    """Raised when an invalid trading symbol is used."""

    pass


class InvalidTimeframeError(TradingAIError):
    """Raised when an unsupported timeframe is requested."""

    pass


class DataValidationError(TradingAIError):
    """Raised when received market data is invalid."""

    pass