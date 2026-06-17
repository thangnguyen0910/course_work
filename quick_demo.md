# Demo & proof runbook

Evidence that the system works end to end: **(1)** the pipeline runs and passes
data-quality checks, **(2)** DataHub shows end-to-end lineage (governance), and
**(3)** Airflow runs the pipeline with all tasks green.

> **Port note:** DataHub GMS uses host port **8080**. To avoid a clash, the Airflow
> webserver is mapped to host **8081** (`airflow/docker-compose.yaml`: `8081:8080`),
> so the two UIs never collide. ClickHouse (8123) stays up throughout.
>
> **Memory note:** DataHub (OpenSearch + GMS + Kafka + MySQL) needs ~3.8 GB on top of
> Airflow + ClickHouse + the pandas job. On a Docker engine with **≤ 8 GB**, running
> the **Airflow pipeline** while DataHub is up will OOM-kill tasks (exit code `-9`).
> Either **stop DataHub before Phase 3** (`datahub docker quickstart --stop`), or raise
> Docker Desktop memory to **12–16 GB** to run both live at once.
>
> Airflow tasks reach ClickHouse/DataHub/Kafka via `host.docker.internal` (set in
> `airflow/docker-compose.yaml`), so those services must be running on the host.

| Service | URL | Login |
|---------|-----|-------|
| ClickHouse | http://localhost:8123/ping | `default` / *(none)* |
| DataHub UI | http://localhost:9002 | `datahub` / `datahub` |
| Airflow UI | http://localhost:8081 | `admin` / `admin` |

Run all commands from the project root. Use `.venv/bin/python` if you have a venv.

---

## Phase 1 — Pipeline runs OK (CLI)

The fastest, most self-contained proof.

```bash
# online store up (8123)
cd clickhouse && docker compose up -d && curl -s http://localhost:8123/ping && cd ..

# run the whole pipeline
.venv/bin/python scripts/run_generator.py    # generate raw + stream data
.venv/bin/python scripts/run_pipeline.py     # bronze → silver → gold → features → clickhouse → lineage
```

**What to capture:**

1. The **summary JSON** printed at the end of `run_pipeline.py` — shows
   `silver_rows`, `gold_fact_rows`, feature row counts, `num_checks_run`,
   `num_warnings`, and `clickhouse_rows`.
2. The **data-quality report** written under `data/reports/` (JSON).
3. A **ClickHouse query** proving features landed:

```bash
docker exec -it $(docker ps -qf name=clickhouse) clickhouse-client -q \
  "SELECT count() FROM ad_features.feat_training_click;
   SELECT * FROM ad_features.feat_user_offline LIMIT 5 FORMAT Vertical"
```

<!-- Proof 1: paste terminal summary + ClickHouse output screenshots below -->
> _Screenshot — pipeline summary JSON:_
>
> _Screenshot — ClickHouse query result:_

### Troubleshooting Phase 1

| Error | Cause & fix |
|-------|-------------|
| `ModuleNotFoundError: No module named 'src'` | Run from the project root, and make sure deps are installed: `.venv/bin/pip install -r requirements.txt`. |
| `ModuleNotFoundError: No module named 'clickhouse_connect'` | Deps not installed: `.venv/bin/pip install -r requirements.txt`. |
| ClickHouse `AUTHENTICATION_FAILED ... password is incorrect` | The official image restricts the `default` user to localhost. The repo ships an override (`clickhouse/users.d/zz-default-network.xml`) that re-opens it; if you have an **old container** created before that override, recreate it: `cd clickhouse && docker compose down -v && docker compose up -d`. |
| `datahub_lineage_emitted: false` (404) | DataHub isn't running — expected in Phase 1; it fail-opens. Start DataHub for Phase 2. |

---

## Phase 2 — DataHub lineage (governance)

DataHub uses 8080 (GMS) + 9002 (UI). Airflow is on 8081, so it can stay up.

```bash
pip install 'acryl-datahub[datahub-docker]'
./scripts/start_datahub.sh                   # UI: http://localhost:9002

# with DataHub up, re-run so lineage is emitted to GMS (8080)
.venv/bin/python scripts/run_pipeline.py
```

**What to capture** (UI at http://localhost:9002, `datahub` / `datahub`):

1. Search a dataset, e.g. `gold.feat_training_click` → open the **Lineage** tab →
   screenshot the end-to-end graph (raw → bronze → silver → gold → ClickHouse).
2. (Optional) The dataset search/list page showing all registered datasets.

Tear down when done: `datahub docker nuke`.

<!-- Proof 2: paste DataHub lineage graph screenshot below -->
> _Screenshot — DataHub lineage graph:_

---

## Phase 3 — Airflow UI with the pipeline running

Airflow's webserver is on host **8081**. On ≤ 8 GB Docker, **stop DataHub first**
(`datahub docker quickstart --stop`) so the pipeline doesn't OOM. ClickHouse stays up.

```bash
cd airflow
cp .env.example .env             # first time only — keep AIRFLOW_UID=50000 on macOS
docker compose up airflow-init   # first time only — wait until it exits
docker compose up -d --build     # --build picks up clickhouse-connect + host overrides
```

In the UI (http://localhost:8081, `admin` / `admin`):

1. Toggle `ad_recommendation_e2e` **ON**, then click **▶ Trigger**.
2. **Grid** view with all tasks **green** (headline screenshot).
3. **Graph** view showing the two parallel tracks (medallion + features).
4. Open one task's **Log** tab and screenshot the run output.

Verify from the CLI too:

```bash
docker exec airflow-airflow-scheduler-1 airflow dags list-runs -d ad_recommendation_e2e
```

> `publish_clickhouse` writes features to ClickHouse on the host via
> `host.docker.internal`. `emit_lineage` emits real lineage when DataHub is up on
> 8080; if DataHub is stopped (to save memory) it **fail-opens** and still turns green
> — capture the lineage graph in Phase 2 instead.

Stop it when done: `cd airflow && docker compose down`.

<!-- Proof 3: paste Airflow Grid + Graph + task log screenshots below -->
> _Screenshot — Airflow Grid (all green):_
>
> _Screenshot — Airflow Graph view:_
>
> _Screenshot — Airflow task log:_

---

## Cleanup

After capturing all screenshots:

```bash
.venv/bin/python scripts/run_clean.py --clickhouse   # remove generated data + truncate ClickHouse

# stop containers
cd clickhouse && docker compose down && cd ..
cd airflow && docker compose down && cd ..
datahub docker nuke                                   # if DataHub was started
```

---

## Suggested capture order

`Phase 1 (CLI run)` → `Phase 2 (DataHub)` → `Phase 3 (Airflow)`.

Phase 1 proves correctness, Phase 2 proves governance, Phase 3 proves
orchestration — together they cover the full "it runs, it's governed, it's
scheduled" story.
