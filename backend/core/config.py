"""
Trading-AI Configuration

This module contains all global configuration
used across the Trading-AI platform.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class AppConfig:
    """Global application configuration."""

    APP_NAME: str = "Trading-AI"
    VERSION: str = "0.1.0"

    DEBUG: bool = True

    BINANCE_FUTURES_BASE_URL: str = "https://fapi.binance.com"

    DEFAULT_TIMEFRAME: str = "15m"

    MAX_SYMBOLS: int = 150

    REFRESH_INTERVAL_SECONDS: int = 10


config = AppConfig()