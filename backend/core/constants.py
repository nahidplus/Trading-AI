"""
Trading-AI Constants

This module contains project-wide constant values.
"""

from enum import Enum


class Exchange(Enum):
    BINANCE = "binance"


class MarketType(Enum):
    FUTURES = "futures"
    SPOT = "spot"


class SignalType(Enum):
    LONG = "LONG"
    SHORT = "SHORT"
    WATCH = "WATCH"
    NONE = "NONE"


class Trend(Enum):
    BULLISH = "Bullish"
    BEARISH = "Bearish"
    SIDEWAYS = "Sideways"


class Priority(Enum):
    HOT = "Hot"
    HIGH = "High"
    NORMAL = "Normal"
    LOW = "Low"


SUPPORTED_TIMEFRAMES = [
    "1m",
    "3m",
    "5m",
    "15m",
    "30m",
    "1h",
    "4h",
    "1d",
]