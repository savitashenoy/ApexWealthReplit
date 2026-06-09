# ApexWealth — Production-Ready Portfolio Management

A full-stack NSE portfolio management app with Flask + PostgreSQL backend and a modern dark/light UI.

## What's New (v2)

- **PostgreSQL persistence** — data survives across Vercel serverless invocations
- **JSON fallback** — works locally without a database (`DATABASE_URL` not required for dev)
- **Live price polling** — auto-refreshes every 30 seconds with visual pulse animations
- **Mobile responsive** — hamburger sidebar, scrollable tables, responsive cards
- **Skeleton loaders** — shimmer placeholders while data loads
- **Price pulse animations** — green/red flash when prices update
- **Better empty states** — guided onboarding for new users
- **CSV import** — bulk import holdings from broker exports
- **Benchmark comparison** — portfolio P&L % vs NIFTY 50 on performance tab
- **Chart range selector** — 1D/1W/1M/3M/6M/1Y/5Y on analysis charts
- **Fundamentals viewer** — quarterly/annual financials in analysis tab

## Features

- **Auth** — Login / Signup / Change Password (session stored in localStorage)
- **Dashboard** — Portfolio stats, today's movers
- **Portfolio** — Holdings CRUD, sell positions, asset allocation (donut/bar charts), performance report
- **Watchlist** — Track stocks with live prices and multi-period returns
- **Analysis** — Price chart with range selector, volume, live quote, fundamentals
- **Markets** — NIFTY 50 / SENSEX / Bank NIFTY indices, top gainers/losers

## Tech Stack

- **Backend:** Flask 3 + yfinance (NSE data via `.NS` suffix)
- **Database:** PostgreSQL (psycopg2-binary) with JSON file fallback for local dev
- **Frontend:** Vanilla HTML/CSS/JS + Chart.js 4 + XLSX.js
- **Hosting:** Vercel (serverless Python + static)

## Local Development

```bash
pip install flask flask-cors yfinance pandas numpy psycopg2-binary
cd api
python index.py
# Open http://localhost:5000
```

## Vercel Deployment

### 1. Set up a free PostgreSQL database

Use one of these free-tier options:
- **Neon** — https://neon.tech (recommended, serverless Postgres)
- **Supabase** — https://supabase.com
- **Vercel Postgres** — in Vercel dashboard → Storage

### 2. Deploy

```bash
npm i -g vercel
vercel              # follow prompts
```

### 3. Add environment variable

In Vercel dashboard → Settings → Environment Variables:
```
DATABASE_URL = postgresql://user:password@host/dbname?sslmode=require
```

Redeploy after adding the variable. The schema (tables) is created automatically on first request.

### Notes

- Without `DATABASE_URL`, the app uses JSON files in `/tmp` (data resets on cold starts)
- The `data/` directory is for local development only
- NIFTY 50 price data comes from Yahoo Finance via yfinance
- Top movers are cached for 5 minutes to avoid rate limiting

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | /api/signup | Create account |
| POST | /api/login | Login |
| POST | /api/change-password | Change password |
| GET | /api/holdings/:uid | Get holdings with live prices |
| POST | /api/holdings/:uid | Add holding |
| PUT | /api/holdings/:uid/:id | Edit holding |
| DELETE | /api/holdings/:uid/:id | Delete holding |
| POST | /api/sell/:uid/:id | Sell holding (records trade) |
| GET | /api/watchlist/:uid | Get watchlist |
| POST | /api/watchlist/:uid | Add to watchlist |
| DELETE | /api/watchlist/:uid/:symbol | Remove from watchlist |
| GET | /api/trades/:uid | Get trade history |
| GET | /api/quote/:symbol | Live quote |
| POST | /api/quotes/batch | Batch quotes |
| GET | /api/market/indices | NIFTY/SENSEX/BankNIFTY |
| GET | /api/market/index-chart/:key | Index OHLC chart |
| GET | /api/market/top-movers | NIFTY 50 gainers/losers |
| GET | /api/market/nifty-history | 1Y NIFTY history (benchmark) |
| GET | /api/chart/:symbol | Historical OHLCV |
| GET | /api/fundamentals/:symbol | Financial statements |
| GET | /api/health | Health check |

## Project Structure

```
apexwealth/
├── index.html          # Full frontend SPA (responsive, with all new features)
├── vercel.json         # Vercel deployment config
├── requirements.txt    # Python dependencies
├── api/
│   └── index.py        # Flask API — PostgreSQL + JSON fallback
├── static/
│   └── tickers.json    # 2388 NSE tickers with industry
└── data/               # Local JSON fallback (auto-created)
```
