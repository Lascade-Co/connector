> CI output for this repository is sealed (encrypted with a repo key), see [ADR 0014](https://github.com/Lascade-Co/actions/blob/main/docs/adr/0014-keep-the-runner-public-and-seal-private-output.md).
> Open runs at https://ci.lascade.com/?repo=connector
> Rules: [docs/sealed-output.md](https://github.com/Lascade-Co/actions/blob/main/docs/sealed-output.md)

# Ads & App Analytics ETL Pipeline

This project implements ETL (Extract, Transform, Load) pipelines for Facebook Ads, Google Ads, Google Analytics 4 (GA4), and Google Play Console data, storing it in ClickHouse for analytics and visualization with Metabase.

## 🚀 Quick Start

### Prerequisites
- Docker and Docker Compose
- Git

### Setup
1. Clone the repository:
   ```bash
   git clone <repository-url>
   cd connector
   ```

2. Create required directories:
   ```bash
   mkdir -p volumes/{postgres,clickhouse,metabase}
   ```

3. Start the core services (PostgreSQL + ClickHouse):
   ```bash
   docker compose up -d
   ```

## 🏗️ Architecture

- **PostgreSQL**: Stores pipeline state and metadata
- **ClickHouse**: High-performance data warehouse for ads data
- **Metabase**: Business intelligence and data visualization (optional)

## 📊 Data Sources

### Facebook Ads
- **Schedule**: Daily at 1:10 UTC
- **Groups**: `d1`, `m4`, `d2`
- **Data**: Campaign metrics, ad performance, conversion data

### Google Ads
- **Schedule**: Daily at 3:10 UTC
- **Groups**: `d1`, `m4`, `d2`
- **Data**: Campaign performance, ad metrics, budget information

### Google Analytics 4 (GA4)
- **Schedule**: Daily at 1:30 UTC
- **Groups**: `d1` (configurable)
- **Data**: Traffic sources, user engagement, device analytics, events

### Google Play Console
- **Schedule**: Daily at 5:10 UTC 
- **Groups**: Configurable per app
- **Data**: Install statistics, crash reports, ratings, user acquisition
- **Source**: Google Cloud Storage exports

### App Store Connect
- **Schedule**: Daily at 6:10 UTC
- **Groups**: `d1`, `m4`, `d2`
- **Data**: App metadata, reviews, versions, builds, in-app purchases, TestFlight data
- **Source**: App Store Connect API

## 🛠️ Development

### Running Pipelines

#### Facebook Ads
```bash
python main.py facebook d1c
python main.py esim_facebook d1c
python main.py subscription_facebook d1c
```

Local Facebook API execution is restricted to exact group `d1c`. Other groups
must run in GitHub Actions. The regular `facebook` pipeline loads Insights
metrics plus ads, campaigns, and ad sets, and for the systems in
`CREATIVE_SYSTEMS` also what each ad shows: texts, images, videos and links.
eSIM and subscription Facebook pipelines retain their own creative refresh.

#### Google Ads
```bash
python main.py google d1    # Run group d1
python main.py google m4    # Run group m4
python main.py google d2    # Run group d2
```

#### Google Analytics 4 (GA4)
```bash
python main.py google_analytics d1  # Run group d1

# With backfill (120 days)
GA4_BACKFILL_DAYS=120 python main.py google_analytics d1
```

#### Google Play Console
```bash
python main.py google_play d1  # Run group d1

# With backfill (6 months)
GOOGLE_PLAY_BACKFILL_MONTHS=6 python main.py google_play d1
```

#### App Store Connect
```bash
python main.py app_store d1    # Run group d1
python main.py app_store m4    # Run group m4
python main.py app_store d2    # Run group d2

# With backfill (90 days)
APPSTORE_BACKFILL_DAYS=90 python main.py app_store d1
```

### Configuration

1. **Secrets Setup**:
   - Copy `.dlt/secrets.toml` and configure your credentials
   - Set up `facebook.json`, `google.json`, `google_analytics.json`, and `google_play.json` with account configurations
   - **GA4 requires a dedicated `google_analytics.json` file** with property IDs and OAuth credentials
   - Configure GitHub Secrets for automated workflows
   - CI reaches ClickHouse through a Cloudflare tunnel once `CLICK_HOST`, `CLICK_ROUTE_HTTP`, `CLICK_ROUTE_NATIVE`, `CLICK_ACCESS_CLIENT_ID` and `CLICK_ACCESS_CLIENT_SECRET` are set (see `scripts/clickhouse-tunnel.sh` and the "ClickHouse tunnel" note in `CLAUDE.md`); without them it connects directly
   - The `travel` Postgres sync goes through its own tunnel route once `PG_ROUTE` is also set (see `scripts/postgres-tunnel.sh` and the "Postgres tunnel" note in `CLAUDE.md`); without it Postgres is reached directly

2. **Pipeline Groups**:
   - Each platform has multiple groups (d1, m4, d2)
   - Groups contain different sets of ad accounts or apps
   - Configure in `facebook.json` / `google.json` / `google_play.json` / `google_analytics.json`

## 📈 Metabase Integration (Optional)

### Starting Metabase
```bash
# Start all services including Metabase
docker compose --profile metabase up -d

# Or start only Metabase
docker compose up metabase -d

# Stop Metabase
docker compose stop metabase
```

### Connecting to ClickHouse

1. Access Metabase at http://localhost:3000
2. Add ClickHouse as a data source:
   - **Host**: `clickhouse` (Docker service name)
   - **Port**: `8123` (HTTP port)
   - **Database**: `travel`
   - **Username**: `traveler`
   - **Password**: `EAAJbOELsc3wBO5Rvi9lQyZCVTI`

## 🔄 Automated Workflows

GitHub Actions automatically run the ETL pipelines:

- **Facebook ETL**: Daily at 1:10 UTC across all groups
- **GA4 ETL**: Daily at 1:30 UTC across all groups
- **Google Ads ETL**: Daily at 3:10 UTC across all groups
- **Google Play ETL**: Daily at 5:10 UTC (configure as needed)
- **App Store ETL**: Daily at 6:10 UTC across all groups

Workflows can also be triggered manually from the GitHub Actions tab.

### Manual Backfill Workflows

For Google Ads, open **Actions → Google Ads Backfill → Run workflow**:

- **Account ID / all**: enter one configured Google Ads account ID or `all`.
- **Group / all**: select a group, or `all` to read every configured Google group.
  A specific account with group `all` runs only its matching configured group.
  Selecting `all` for both fields backfills every configured Google account.
  Individual group choices must exist in `GOOGLE_GROUPS`.
- **Start date** and **End date**: enter inclusive dates as `YYYY-MM-DD`.
  GitHub Actions has no native calendar picker for workflow inputs.

For example, select account `2749505452`, group `d1`, start `2026-09-01`,
and end `2026-10-30`. Dates follow each Google Ads account's reporting timezone;
today's results are provisional. The backfill merges ad metrics, conversion
actions, and campaign metrics into their existing tables, and the finer results
(impression share, country, device, keyword and search term). It does not refresh
shared campaign budgets or account-directory tables. It cannot fill in change
history or daily settings either: Google keeps the first for 30 days, which every
daily run reads in full, and does not keep the second. Google backfills and daily
Google loads run one at a time to protect their shared staging tables.

The **Unified Manual Backfill** workflow (`.github/workflows/backfill.yml`)
continues to provide group and day-count backfills for the other pipelines.
For travel Facebook, **facebook_feed** chooses what to reload: the main Insights,
the results by country, or the results by placement.

## 📁 Project Structure

```
connector/
├── .github/workflows/          # GitHub Actions workflows
│   ├── _reusable-etl.yml      # Shared job template
│   ├── backfill.yml           # Manual backfill entry point
│   ├── google-backfill.yml    # Google account/group and inclusive-date backfills
│   ├── daily-facebook.yml     # Facebook Ads ETL schedule
│   ├── daily-ga4.yml          # GA4 ETL schedule
│   ├── daily-google-ads.yml   # Google Ads ETL schedule
│   ├── daily-google-ads-d2.yml # Google Ads ETL schedule for D2, with its own secret
│   ├── daily-google-play.yml  # Google Play ETL schedule
│   └── main.yml               # Default workflow (dispatch)
├── pipelines/                 # ETL pipeline definitions
│   ├── facebook/              # Facebook Ads pipeline
│   ├── google/                # Google Ads pipeline
│   ├── google_analytics/      # GA4 pipeline
│   ├── google_play/           # Google Play Console pipeline
│   └── pg/                    # PostgreSQL replication pipeline
├── google_analytics/          # GA4 dlt source (customized)
│   ├── README.md              # GA4 setup guide
│   ├── helpers/               # GA4 helper utilities
│   └── settings.py            # GA4 configuration defaults
├── facebook_ads/              # Facebook Ads dlt source (customized)
├── google_ads/                # Google Ads helpers and setup scripts
├── pg_replication/            # Logical replication helpers
├── docker-compose.yml         # Local development services
├── main.py                    # Pipeline runner
├── requirements.txt           # Python dependencies
└── utils.py                   # Shared helpers
```

## 🔧 Services

### PostgreSQL (Port 5432)
- Database: `analytics`
- User: `django`

### ClickHouse (Ports 8123, 9000)
- Database: `travel`
- User: `traveler`

### Metabase (Port 3000) - Optional
- Access: http://localhost:3000
- Data directory: `./volumes/metabase/`

## 🚨 Troubleshooting

### Check Service Status
```bash
docker compose ps
```

### View Logs
```bash
# All services
docker compose logs

# Specific service
docker compose logs clickhouse
docker compose logs metabase
```

### Restart Services
```bash
# Restart all
docker compose restart

# Restart specific service
docker compose restart clickhouse
```

### Database Connections
- PostgreSQL: `localhost:5432/analytics`
- ClickHouse HTTP: `localhost:8123/travel`
- ClickHouse Native: `localhost:9000/travel`

## 🔐 Security Notes

- Database passwords are stored in environment variables
- Production deployments should use proper secret management
- Metabase should be secured with authentication in production
- Consider using Docker secrets for sensitive data
