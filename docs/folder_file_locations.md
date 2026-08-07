backend/

│
├── main.py                     ← Project Entry Point
│
├── scanner/
│   ├── realtime_scanner.py
│   ├── pair_processor.py
│   ├── watchlist_scanner.py
│   └── scanner_summary.py
│
├── behaviour/
│   ├── crossover_detector.py
│   ├── crossover_filter.py
│   ├── crossover_history.py
│   ├── trend_analyzer.py          ← NEW
│   ├── ema200_analyzer.py         ← NEW
│   ├── alert_manager.py           ← NEW
│   ├── volume_filter.py           ← FUTURE
│   ├── oi_filter.py               ← FUTURE
│   └── funding_filter.py          ← FUTURE
│
├── indicators/
│   ├── moving_average.py
│   ├── ema200.py                  ← NEW
│   ├── atr.py                     ← FUTURE
│   ├── volume.py                  ← FUTURE
│   ├── oi.py                      ← FUTURE
│   └── funding.py                 ← FUTURE
│
├── formatter/
│   ├── color_formatter.py         ← NEW
│   ├── header_formatter.py        ← NEW
│   ├── table_formatter.py         ← NEW
│   ├── summary_formatter.py       ← NEW
│   └── number_formatter.py        ← NEW
│
├── core/
│   ├── crossover_pipeline.py
│   ├── trend_pipeline.py          ← NEW
│   └── decision_pipeline.py       ← FUTURE
│
├── exchanges/
│   └── binance/
│       ├── client.py
│       ├── rest.py
│       └── websocket.py           ← FUTURE
│
├── database/
│   ├── crossover_journal.py
│   ├── trend_journal.py           ← FUTURE
│   └── sqlite.py                  ← FUTURE
│
├── data/
│   ├── processor.py
│   └── validator.py               ← FUTURE
│
├── config/
│   ├── watchlist_builder.py
│   ├── settings.py                ← NEW
│   └── timeframe_rules.py         ← NEW
│
├── telegram/                      ← FUTURE
│   ├── bot.py
│   ├── sender.py
│   └── templates.py
│
├── ai/                            ← FUTURE
│   ├── trend_score.py
│   ├── decision_engine.py
│   └── explanation.py
│
└── utils/
    ├── logger.py                  ← NEW
    ├── timer.py                   ← NEW
    └── helpers.py                 ← NEW