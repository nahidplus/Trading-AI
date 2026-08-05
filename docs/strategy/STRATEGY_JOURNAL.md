# Trading-AI Strategy Journal

**Version:** 0.4
**Purpose:**
এই document-এর উদ্দেশ্য হলো project-এর মূল trading philosophy, observation, hypothesis এবং design decision সংরক্ষণ করা। এখানে থাকা কোনো idea সরাসরি production feature নয়। প্রতিটি idea backtest ও বাস্তব data দ্বারা যাচাই করার পরই implementation করা হবে।

---

# Core Philosophy

## Principle 1

**Crossover is an Attention Signal, NOT an Entry Signal.**

MA7 এবং MA25 crossover হওয়ার অর্থ এই নয় যে সঙ্গে সঙ্গে BUY বা SELL করতে হবে।

Crossover-এর কাজ হলো trader-কে notify করা যে একটি সম্ভাব্য গুরুত্বপূর্ণ market event ঘটেছে।

এরপর market structure, momentum এবং price behaviour পর্যবেক্ষণ করে সিদ্ধান্ত নিতে হবে।

---

## Principle 2

**Human makes the final trading decision.**

AI-এর কাজ:

* Market monitor করা
* গুরুত্বপূর্ণ setup শনাক্ত করা
* Market explain করা
* Risk highlight করা
* Position monitor করা

AI-এর কাজ নয়:

* Blind BUY signal দেওয়া
* Blind SELL signal দেওয়া
* মানুষের judgement সম্পূর্ণ replace করা

---

## Principle 3

**Price Behaviour is more important than Indicator.**

Indicator শুধুমাত্র market-এর summary।

Final decision নেওয়া হবে price structure, momentum এবং market behaviour দেখে।

---

# Observation #001

## Long Separation + Fresh Crossover

যদি MA7 এবং MA25 দীর্ঘ সময় আলাদা থাকার পর crossover করে, তাহলে অবশ্যই trader-কে notify করতে হবে।

Notification-এর উদ্দেশ্য entry নয়।

Notification-এর উদ্দেশ্য:

"এই chart এখন মনোযোগ দিয়ে দেখার মতো।"

---

# Observation #002

## Observe after Crossover

Crossover-এর পরপরই position নেওয়া বাধ্যতামূলক নয়।

প্রথম কয়েকটি candle (বর্তমান ধারণা: প্রায় ৮টি) পর্যবেক্ষণ করা হবে।

Observation-এর বিষয়:

* Higher High হচ্ছে কি?
* Higher Low হচ্ছে কি?
* Momentum বাড়ছে নাকি কমছে?
* Pullback healthy নাকি weak?
* Price structure trend support করছে কি?

এই parameter-গুলো ভবিষ্যতে backtest করে optimize করা হবে।

---

# Observation #003

## Weak Continuation

এমন হতে পারে:

* Crossover হয়েছে।
* প্রথম ২-৩টি candle অনেক উপরে গেছে।
* এরপর momentum ধীরে ধীরে দুর্বল হয়েছে।
* Price এখনও MA25-এর উপরে আছে।

এই পরিস্থিতিতে শুধুমাত্র MA crossover-এর কারণে LONG recommendation দেওয়া যাবে না।

AI শুধুমাত্র market condition report করবে।

---

# Observation #004

## Position Monitoring is More Valuable than Entry

Entry নেওয়ার পর AI-এর আসল কাজ শুরু হবে।

AI position monitor করবে।

যেমন:

* Trend শক্তিশালী হচ্ছে?
* Momentum কমছে?
* Pullback healthy?
* Exit consider করা উচিত?
* Partial profit নেওয়া উচিত?

AI trade-এর পুরো lifecycle monitor করবে।

---

# Observation #005

## Fixed Take Profit is Optional

সবসময় fixed TP ব্যবহার করা হবে না।

কারণ:

* অনেক trend TP-এর অনেক পরে continue করে।
* অনেক সময় market-এর বড় অংশ miss হয়ে যায়।

AI market behaviour অনুযায়ী position manage করতে সাহায্য করবে।

---

# Research Rules

যে কোনো নতুন feature production-এ যাওয়ার আগে:

✓ Historical Backtest

✓ Different Market Conditions

* Bull Market
* Bear Market
* Sideways Market

✓ Performance Comparison

* Win Rate
* Profit Factor
* Drawdown
* Total Return

Evidence ছাড়া কোনো feature production-এ যাবে না।

---

# Project Motto

> Data before Opinion.

> Evidence before Confidence.

> Research before Production.

> AI assists. Human decides.

---

# Future Research Ideas

* Cross Age Analysis
* Momentum Score
* Pullback Quality
* Position Health Score
* Trend Strength Index
* Multi-timeframe Alignment
* Volume Confirmation
* Open Interest Analysis
* Funding Rate Analysis
* Dynamic Exit Engine

---

# Notes

এই document পরিবর্তন করা যাবে।

কোনো observation চূড়ান্ত সত্য নয়।

যদি backtest কোনো hypothesis ভুল প্রমাণ করে, তাহলে document update করা হবে।

Project-এর লক্ষ্য সঠিক প্রমাণিত হওয়া নয়।

Project-এর লক্ষ্য হলো বাস্তব data থেকে শেখা এবং ক্রমাগত উন্নতি করা।

Core Principle #01

Primary trading decisions will be based on the 5-minute timeframe.

The 1-hour timeframe provides market bias.

The 15-minute timeframe validates trend strength.

The 1-minute timeframe is used only for execution refinement and trade management, not as the primary source of trading signals.

Hypothesis 1: Crossover-এর আগে candle low অনেক সময় MA7-এর উপরে উঠতে শুরু করে।
Hypothesis 2: MA7 ও MA25-এর gap কমতে থাকে।
Hypothesis 3: MA7-এর উপরে ধারাবাহিক close crossover-এর সম্ভাবনা বাড়ায়।

আমি চাই AI check করুক:

টানা ৩–৪টি candle-এর Low কি MA7-এর উপরে?
MA7 কি flat না হয়ে উপরের দিকে ঢালু (slope positive)?
MA7 ও MA25-এর gap কি কমছে?

এই তিনটা একসাথে হলে alert-এর quality অনেক ভালো হবে।

কোনো module কখনো শুধু একটি candle-এর উপর ভিত্তি করে সিদ্ধান্ত নেবে না। প্রতিটি module একটি behaviour window বিশ্লেষণ করবে।

Scanner identifies opportunities. Human makes the trade