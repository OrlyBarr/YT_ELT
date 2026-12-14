# YT_ELT — YouTube Channel ELT Pipeline

An end-to-end **ELT pipeline** that extracts video statistics for a YouTube channel from the **YouTube Data API v3**, loads them into **PostgreSQL** (a `staging` layer and a transformed `core` layer), and validates the data with **Soda**. It is orchestrated by **Apache Airflow** and runs in **Docker Compose**.

![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9.2-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-13-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Soda](https://img.shields.io/badge/Soda%20Core-3.3.14-2CB67D)

---

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [The DAGs](#the-dags)
- [Data Model](#data-model)
- [Data Quality](#data-quality)
- [Getting Started](#getting-started)
- [Running the Pipeline](#running-the-pipeline)
- [Dashboard](#dashboard)
- [Testing](#testing)
- [CI/CD](#cicd)
- [Troubleshooting](#troubleshooting)

---

## Architecture

```mermaid
flowchart LR
    A[YouTube Data API v3] --> B["produce_json<br/>extract → data/YT_data_&lt;date&gt;.json"]
    B --> C["update_db<br/>staging.yt_api → core.yt_api"]
    C --> D["data_quality<br/>Soda scans (staging + core)"]
    D --> E["build_dashboard<br/>data/dashboard/yt_dashboard.html"]
    C -.-> P[(PostgreSQL<br/>ELT database)]
```

The three DAGs are chained with `TriggerDagRunOperator`, so only `produce_json` has a schedule (**daily at 14:00, Asia/Jerusalem**). The others are triggered when the previous DAG succeeds.

All services run in Docker:

| Service             | Purpose                                                                 |
|---------------------|-------------------------------------------------------------------------|
| `postgres`          | One Postgres 13 instance holding 3 databases: Airflow metadata, Celery result backend, and the ELT warehouse |
| `redis`             | Celery message broker                                                   |
| `airflow-init`      | Migrates the metadata DB and creates the admin user                    |
| `airflow-webserver` | Airflow UI on [http://localhost:8080](http://localhost:8080)            |
| `airflow-scheduler` | Schedules DAG runs                                                      |
| `airflow-worker`    | Celery worker that executes tasks                                       |

---

## Tech Stack

- **Orchestration:** Apache Airflow 2.9.2 (CeleryExecutor)
- **Language:** Python 3.10
- **Storage:** PostgreSQL 13
- **Broker:** Redis 7.2
- **Data quality:** Soda Core (`soda-core-postgres`)
- **Testing:** pytest
- **Containerization:** Docker & Docker Compose; custom Airflow image published to Docker Hub
- **CI/CD:** GitHub Actions

---

## Project Structure

```
YT_ELT/
├── dags/
│   ├── main.py                       # Defines the 3 DAGs and their dependencies
│   ├── api/
│   │   └── video_stats.py            # Extract: YouTube API calls + save to JSON
│   ├── datawarehouse/
│   │   ├── dwh.py                    # staging_table / core_table tasks
│   │   ├── data_loading.py           # Reads the day's JSON file
│   │   ├── data_modification.py      # insert / update / delete rows
│   │   ├── data_transformation.py    # Duration parsing + Video_Type
│   │   └── data_utils.py             # Connection, schema & table creation
│   ├── dataquality/
│   │   └── soda.py                   # BashOperator running `soda scan`
│   └── dashboard/
│       ├── build_dashboard.py        # Reads core.yt_api, writes the HTML dashboard
│       └── template.html             # Dashboard page (Chart.js), data injected at build time
├── include/soda/
│   ├── configuration.yml             # Soda data source (Postgres)
│   └── checks.yml                    # Data quality checks
├── docker/postgres/
│   └── init-multiple-databases.sh    # Creates metadata / celery / ELT databases
├── tests/
│   ├── conftest.py                   # pytest fixtures
│   ├── unit_test.py                  # Variables, connection, DAG integrity
│   └── integration_test.py           # Real YouTube API + real Postgres
├── data/                             # Daily JSON extracts (one sample is committed)
├── .github/workflows/
│   └── ci-cd_yt-elt.yaml             # Build/push image + tests
├── docker-compose.yaml
├── Dockerfile                        # Custom Airflow image
└── requirements.txt
```

---

## The DAGs

### 1. `produce_json` — Extract
Scheduled daily at `0 14 * * *` (Asia/Jerusalem).

| Task | Description |
|------|-------------|
| `get_playlist_id` | Resolves the channel handle to its **uploads** playlist ID |
| `get_video_ids` | Pages through the playlist (50 per page) to collect every video ID |
| `extract_video_data` | Fetches `snippet`, `contentDetails` and `statistics` in batches of 50 |
| `save_to_json` | Writes `data/YT_data_<YYYY-MM-DD>.json` |
| `trigger_update_db` | Triggers the `update_db` DAG |

Sample record:
```json
{
    "video_id": "v9QtM6qnG50",
    "title": "I Built A City To Save Kids From Illegal Labor",
    "publishedAt": "2026-09-19T16:00:01Z",
    "duration": "PT19M3S",
    "viewCount": "5132606",
    "likeCount": "431107",
    "commentCount": "29793"
}
```

### 2. `update_db` — Load & Transform

| Task | Description |
|------|-------------|
| `update_staging` | Loads today's JSON into `staging.yt_api` |
| `update_core` | Reads `staging.yt_api`, transforms each row, loads into `core.yt_api` |
| `trigger_data_quality` | Triggers the `data_quality` DAG |

Each run **fully syncs** the target table. Existing `Video_ID`s are updated, new ones are inserted, and IDs that are no longer in the source are deleted.

### 3. `data_quality` — Validate

| Task | Description |
|------|-------------|
| `soda_test_staging` | Runs Soda checks against `staging.yt_api` |
| `soda_test_core` | Runs Soda checks against `core.yt_api` |
| `build_dashboard` | Rebuilds `data/dashboard/yt_dashboard.html` from `core.yt_api`. It runs only if the core checks pass |

---

## Data Model

Both layers use a table named `yt_api` with quoted, mixed-case column names.

| Column | `staging.yt_api` | `core.yt_api` |
|--------|------------------|---------------|
| `Video_ID` | `VARCHAR(11)` PK | `VARCHAR(11)` PK |
| `Video_Title` | `TEXT` | `TEXT` |
| `Upload_Date` | `TIMESTAMP` | `TIMESTAMP` |
| `Duration` | `VARCHAR(20)` (ISO-8601, e.g. `PT19M3S`) | `INTERVAL` (e.g. `00:19:03`, or `1 day 00:00:02` for a video of 24 hours or more) |
| `Video_Type` | — | `VARCHAR(10)`: `Short` (≤ 60s) or `Normal` |
| `Video_Views` | `BIGINT` | `BIGINT` |
| `Likes_Count` | `BIGINT` | `BIGINT` |
| `Comments_Count` | `BIGINT` | `BIGINT` |

**Transformations (staging → core):**
- The ISO-8601 duration (`PT1H2M3S`) is parsed and stored as `INTERVAL`, a length of time with no upper limit.
- `Video_Type` is derived from the duration: `Short` if ≤ 60 seconds, otherwise `Normal`.

---

## Data Quality

[`include/soda/checks.yml`](include/soda/checks.yml) runs against both schemas:

- The table is not empty
- All expected columns exist, and the three count columns are `BIGINT`
- No missing or duplicate `Video_ID`, and every ID is 11 characters of `A-Z a-z 0-9 _ -`
- No missing or empty `Video_Title`, and no missing `Upload_Date`
- No `Upload_Date` in the future
- No negative views, likes or comments
- `Likes_Count` is never greater than `Video_Views`
- `Comments_Count` is never greater than `Video_Views`

[`include/soda/checks_core.yml`](include/soda/checks_core.yml) runs on core only, because staging has no `Video_Type` and keeps `Duration` as text:

- `Video_Type` exists, is never missing and is either `Short` or `Normal`
- `Duration` is an `INTERVAL` column
- `Video_Type` agrees with `Duration` (`Short` if 60 seconds or less)

**Delete guard.** Each load deletes videos that are no longer in the new data. Before it changes anything, `update_db` stops with an error if the incoming data is empty, or if the load would delete more than 5% of the rows already in the table (at least 5 rows are always allowed). This protects the tables from an empty or partial API response. The limits are `MAX_DELETE_FRACTION` and `MIN_DELETE_ALLOWANCE` in `data_utils.py`.

---

## Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (at least 4 GB RAM and 2 CPUs allocated)
- A **YouTube Data API v3** key from the [Google Cloud Console](https://console.cloud.google.com/apis/library/youtube.googleapis.com)
- The handle of the YouTube channel you want to track (e.g. `MrBeast`)

### 1. Clone the repository

```bash
git clone https://github.com/OrlyBarr/YT_ELT.git
cd YT_ELT
```

### 2. Create a `.env` file

Create `.env` in the project root. It is git-ignored, so never commit it.

```dotenv
# Docker Hub image
DOCKERHUB_NAMESPACE=<your-dockerhub-user>
DOCKERHUB_REPOSITORY=<your-image-repo>
IMAGE_TAG=latest

# Postgres connection
POSTGRES_CONN_USERNAME=postgres
POSTGRES_CONN_PASSWORD=<password>
POSTGRES_CONN_HOST=postgres
POSTGRES_CONN_PORT=5432

# Airflow metadata database
METADATA_DATABASE_NAME=airflow_metadata_db
METADATA_DATABASE_USERNAME=<user>
METADATA_DATABASE_PASSWORD=<password>

# Celery result backend database
CELERY_BACKEND_NAME=celery_results_db
CELERY_BACKEND_USERNAME=<user>
CELERY_BACKEND_PASSWORD=<password>

# ELT warehouse database
ELT_DATABASE_NAME=elt_db
ELT_DATABASE_USERNAME=<user>
ELT_DATABASE_PASSWORD=<password>

# Airflow
AIRFLOW_UID=50000
AIRFLOW_WWW_USER_USERNAME=airflow
AIRFLOW_WWW_USER_PASSWORD=<password>
FERNET_KEY=<fernet-key>

# YouTube
API_KEY=<youtube-api-key>
CHANNEL_HANDLE=<channel-handle>
```

Generate a Fernet key with:
```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

> **How config reaches Airflow:** `docker-compose.yaml` maps these values to `AIRFLOW_VAR_API_KEY`, `AIRFLOW_VAR_CHANNEL_HANDLE` and `AIRFLOW_CONN_POSTGRES_DB_YT_ELT`. They are read as Airflow Variables/Connections from the environment, so they **won't appear in the Airflow UI** but `Variable.get()` still works.

### 3. Build or pull the Airflow image

The compose file uses `${DOCKERHUB_NAMESPACE}/${DOCKERHUB_REPOSITORY}:latest`. Either pull it from Docker Hub or build it locally:

```bash
docker build -t <your-dockerhub-user>/<your-image-repo>:latest .
```

### 4. Start the stack

```bash
docker compose up -d
```

Open the Airflow UI at **[http://localhost:8080](http://localhost:8080)** and log in with `AIRFLOW_WWW_USER_USERNAME` / `AIRFLOW_WWW_USER_PASSWORD`.

To stop it:
```bash
docker compose down        # stop containers
docker compose down -v     # also wipe the Postgres volume (re-runs DB init script)
```

---

## Running the Pipeline

1. In the Airflow UI, **unpause** all three DAGs: `produce_json`, `update_db` and `data_quality`. New DAGs start paused.
2. Trigger `produce_json` manually, or wait for the daily 14:00 run.
3. `update_db` and `data_quality` run automatically in sequence.

> **When does the daily run happen?** The schedule runs inside Docker on your computer, so the computer and Docker Desktop must be on at 14:00. If they were off, Airflow runs the most recent missed run as soon as the stack starts (`catchup=False` skips older ones). The date shown on a run in the UI is its **logical date**, the *start* of the 24-hour interval it covers, so a run made today can be labelled with an earlier date. The data itself is always current: the JSON file is named with today's date.

Query the results from your host (Postgres is exposed on port **5433**):

```bash
psql -h localhost -p 5433 -U <ELT_DATABASE_USERNAME> -d <ELT_DATABASE_NAME>
```
```sql
SELECT "Video_Type", COUNT(*), SUM("Video_Views")
FROM core.yt_api
GROUP BY "Video_Type";
```

Run a Soda scan by hand:
```bash
docker exec -it airflow-worker soda scan -d pg_datasource \
  -c /opt/airflow/include/soda/configuration.yml \
  -v SCHEMA=core /opt/airflow/include/soda/checks.yml
```

---

## Dashboard

After every successful `data_quality` run, the `build_dashboard` task writes a self-contained HTML dashboard to `data/dashboard/yt_dashboard.html`. Open it in a browser from your host. It needs internet access to load Chart.js.

It shows:

- **Videos uploaded per day, week or month**, split into Normal videos and Shorts.
- **Uploads by day of week** and **median views per video by day of week**, with a comparison table.
- **Views and likes** by upload period, plus KPI tiles and the top 10 videos by views.
- **Last 8 samples**: the video ID count, total views and total likes at each of the last 8 daily extracts, today's included, with the growth since the previous one. `core.yt_api` keeps only the latest values, so this history is read from the `data/YT_data_<date>.json` files. Deleting old extracts shortens it.
- A date-range filter (30 days to all time) and a grouping switch.

The page reloads itself every 15 minutes, so an open tab picks up new DWH data after the next pipeline run. It warns when the data is 2 or more days old. To rebuild it by hand:

```bash
docker exec airflow-worker python /opt/airflow/dags/dashboard/build_dashboard.py
```

The core table holds the latest snapshot of each video, so views and likes are lifetime totals as of the last load. Upload dates are in UTC.

---

## Testing

The tests run inside the worker container (`tests/` is mounted at `/opt/airflow/tests`):

```bash
docker exec -it airflow-worker pytest tests/                                  # all tests
docker exec -it airflow-worker pytest tests/unit_test.py                      # unit tests only
docker exec -it airflow-worker pytest tests/unit_test.py::test_dags_integrity # a single test
```

| File | What it covers |
|------|----------------|
| `unit_test.py` | Mocked Airflow Variables and Connection, plus **DAG integrity**: no import errors, exactly 3 DAGs, and task counts of 5 / 3 / 3 |
| `integration_test.py` | A real call to the YouTube API (expects HTTP 200) and a real `SELECT 1` on the ELT database |

> If you add or remove tasks, update the expected task counts in `test_dags_integrity`.

---

## CI/CD

The GitHub Actions workflow [`.github/workflows/ci-cd_yt-elt.yaml`](.github/workflows/ci-cd_yt-elt.yaml) runs on **GitHub's servers**, so your computer doesn't need to be on. It starts in three ways:

| Trigger | When |
|---------|------|
| `push` | A push to `main` or `feature/*` |
| `pull_request` | A pull request to `main` |
| `workflow_dispatch` | Manually: **Actions → CI-CD Pipeline → Run workflow** |

```mermaid
flowchart LR
    A[push / PR / manual run] --> B{Dockerfile or<br/>requirements.txt changed?<br/>or manual run}
    B -- yes --> C[Build & push image<br/>to Docker Hub]
    B -- no --> D
    C --> D{dags/, include/ or<br/>docker-compose.yaml changed?<br/>or manual run}
    D -- yes --> E[docker compose up] --> F[pytest: unit + integration] --> G[End-to-end DAG runs] --> H[docker compose down]
```

### Job 1: `build-and-push-image`

| Step | What it does |
|------|--------------|
| Get changed files | Checks whether `Dockerfile` or `requirements.txt` changed |
| Set up Docker Buildx | Prepares the Docker image builder |
| Log in to DockerHub | Uses `DOCKERHUB_USERNAME` + `DOCKERHUB_PASSWORD` |
| Build and push Docker image | Runs the Dockerfile (`pip install -r requirements.txt`) and pushes the image as `latest` and `<commit-sha>` |

### Job 2: `unit-and-integration-and-e2e-tests` (runs after job 1)

| Step | What it does |
|------|--------------|
| Get changed files | Checks whether `dags/`, `include/` or `docker-compose.yaml` changed |
| Set up Docker Compose | `docker compose up -d` starts the whole stack on the GitHub machine, pulling the image from Docker Hub |
| Run Unit and Integration Tests | `pytest tests/ -v` inside `airflow-worker` |
| Run End-to-End DAG Tests | `airflow dags test` for `produce_json`, `update_db` and `data_quality`: real YouTube API data, loaded into Postgres and checked with Soda |
| Tear down Docker Compose | `docker compose down` |

Each step runs only if the relevant files changed **or** the run was started manually:

```yaml
if: steps.changed-files-tests.outputs.any_changed == 'true' || github.event_name == 'workflow_dispatch'
```

A push that changes only other files, such as the README, finishes in seconds with these steps shown as skipped (⊘). To run the full pipeline at any time, click **Run workflow**.

### Required repository settings

Set these under **Settings → Secrets and variables → Actions**:

| Type | Name |
|------|------|
| Secret | `API_KEY`, `FERNET_KEY`, `DOCKERHUB_PASSWORD` |
| Secret | `AIRFLOW_WWW_USER_USERNAME`, `AIRFLOW_WWW_USER_PASSWORD` |
| Secret | `POSTGRES_CONN_USERNAME`, `POSTGRES_CONN_PASSWORD`, `POSTGRES_CONN_HOST` (`postgres`), `POSTGRES_CONN_PORT` (`5432`) |
| Secret | `METADATA_DATABASE_NAME`, `METADATA_DATABASE_USERNAME`, `METADATA_DATABASE_PASSWORD` |
| Secret | `CELERY_BACKEND_NAME`, `CELERY_BACKEND_USERNAME`, `CELERY_BACKEND_PASSWORD` |
| Secret | `ELT_DATABASE_NAME`, `ELT_DATABASE_USERNAME`, `ELT_DATABASE_PASSWORD` |
| Variable | `DOCKERHUB_NAMESPACE`, `DOCKERHUB_REPOSITORY`, `DOCKERHUB_USERNAME` |
| Variable | `AIRFLOW_UID` (`50000`), `CHANNEL_HANDLE` |

> `POSTGRES_CONN_HOST` must be `postgres`, the service name in Docker Compose, not `localhost`.

### Getting a new image on your computer

After CI pushes a new image, `docker compose up -d` alone keeps using the `latest` you already have. To download the new one:

```bash
docker compose pull
docker compose up -d
```

> **Local vs. CI:** `docker-compose.yaml` is committed in "CI mode": the `env_file: .env` lines are commented out and the database variables are passed explicitly to the `postgres` service. It still works locally, because Docker Compose reads `.env` from the project root to substitute every `${...}` value.

---

## Troubleshooting

| Problem | Cause / Fix |
|---------|-------------|
| DAGs fail to import / `KeyError: Variable API_KEY does not exist` | `video_stats.py` reads `API_KEY` and `CHANNEL_HANDLE` at import time. Make sure both are set in `.env`. |
| `update_db` fails with `FileNotFoundError` | It reads `data/YT_data_<today>.json`, so `produce_json` must have run **today** first. |
| Port 5432 already in use | The compose file maps Postgres to host port **5433** to avoid a local Postgres install. |
| Databases missing after changing `.env` | The DB init script only runs on the first volume creation. Run `docker compose down -v` and start again. |
| CI run is green but the test steps show ⊘ | The steps were skipped because no file in `dags/`, `include/` or `docker-compose.yaml` changed. Use **Run workflow** to run everything. |
| `pull access denied` for the Airflow image | Build the image locally (step 3) or check `DOCKERHUB_NAMESPACE`/`DOCKERHUB_REPOSITORY`. |

---

## Author

**Orly Barr** — [GitHub @OrlyBarr](https://github.com/OrlyBarr)
