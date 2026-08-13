# Trading-AI Architecture

Version: 1.0

Status: Designing

---

# Architecture Philosophy

Trading-AI is designed as a modular trading intelligence platform.

Every component has a single responsibility.

No module directly depends on trading logic except the Strategy Engine.

Every module communicates through clearly defined interfaces.

The architecture is designed to be scalable, maintainable, testable, and extensible.

---

# High Level Architecture

                Binance Futures
                       │
                       ▼
              Market Data Engine
                       │
                       ▼
              Indicator Engine
                       │
                       ▼
             Market Context Engine
                       │
                       ▼
               Strategy Engine
                       │
                       ▼
               Scoring Engine
                       │
                       ▼
               AI Analysis Engine
                       │
                       ▼
              Dashboard & Alerts

---

# Core Modules

## Market Data Engine

Responsibilities

- Binance REST API
- Binance WebSocket
- OHLCV
- Live Price
- Open Interest (source-native unknown-unit evidence: Binance units are undocumented, unknown unit is not equivalent to dimensionless, and no CanonicalUnit/CanonicalQuantity is attached until semantics are proven — see ADR-002)
- Funding Rate
- Exchange Information
- Market Statistics

---

## Indicator Engine

Responsibilities

- EMA
- ATR
- Volume Analysis
- Volume Surge
- Open Interest Change (unit-invariant derived feature only; any future OI-derived feature must pass the policy evaluation in backend/domain/oi_policy.py before reaching the feature/signal layer — see ADR-002)
- Price Change
- Future Indicators

---

## Market Context Engine

Responsibilities

- Overall Market Direction
- BTC Trend
- ETH Trend
- Major Coin Analysis
- Market Strength

---

## Strategy Engine

Responsibilities

- Trading Rules
- Multi-Timeframe Confirmation
- Entry Validation
- Exit Validation
- Signal Generation

---

## Scoring Engine

Responsibilities

- Signal Score
- Confidence Score
- Coin Health Score
- Market Health Score
- Risk Score

---

## AI Analysis Engine

Responsibilities

- Explain Every Decision
- Generate Trading Summary
- Highlight Strengths
- Highlight Weaknesses
- Recommend Action

---

## Dashboard

Responsibilities

- Live Scanner
- Hot Coins
- Watchlist
- Active Signals
- Market Overview

---

## Alert Engine

Responsibilities

- Desktop Notification
- Future Telegram Support
- Future Discord Support

## Data Flow

Binance Futures
        │
        ▼
Connection Manager
        │
        ▼
Market Data Engine
        │
        ▼
Data Cache
        │
        ▼
Indicator Engine
        │
        ▼
Market Context Engine
        │
        ▼
Strategy Engine
        │
        ▼
Scoring Engine
        │
        ▼
AI Analysis Engine
        │
        ▼
Dashboard
        │
        ▼
Alert Engine
---

# Design Principles

- Modular
- Event Driven
- Low Coupling
- High Cohesion
- Scalable
- Testable
- Configurable
- Explainable

---

# Future Expansion

The architecture must support additional modules without major redesign.

Examples

- Whale Tracker
- Smart Money Tracker
- Liquidation Detector
- News Engine
- AI Debate Engine
- Portfolio Manager
- Auto Trading

---

Current Status

Architecture Design In Progress