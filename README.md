**Package set: B**: `scikit-learn/scikit-learn` (large), `dask/dask`, `plotly/plotly.py`

## Table of contents

1. [Setup and running](#setup-and-running)
2. [Repository layout](#repository-layout)
3. [Task 1: Extract](#task-1-extract-from-github)
4. [Task 2: Load](#task-2-load-to-duckdb)
5. [Task 3: dbt](#task-3-dbt-transformations-and-tests)
6. [Task 4: Validation](#task-4-validation)
7. [Task 5: Health model and ranking](#task-5-health-model-and-ranking)
8. [Task 6: Plots](#task-6-plots)
9. [Extended items](#extended-items)

---

## Setup and running

### Requirements

- Python 3.11
- A GitHub personal access token (classic, `repo` scope, so the same token can also clone this private repo for the deployment)

### Setup

```bash
git clone https://github.com/natchan19/dp2-package-health.git
cd dp2-package-health

python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Create a `.env` file in the project root (it is git-ignored; see `.env.example`):

```
GITHUB_TOKEN=your_token_here
```

`main.py` loads `.env` with `python-dotenv`. If `GITHUB_TOKEN` is not set (for example, on the Prefect server), the token is read from the Prefect Secret block `fpc8rb-pat` instead. The token never appears in the code or the repository.

dbt reads its connection from `profiles.yml` in the project root (`dbt build --profiles-dir .`), which points at `packages.duckdb` with a relative path.

### Run

```bash
python main.py
```

This runs the whole pipeline: extract → load → dbt build → validate → model → plot.

### Expected runtime

| Run | Runtime |
|---|---|
| First (full) run, GraphQL mode | about 3.5–4 minutes for the whole flow (extract: 198 s) |
| Incremental run | about 15 seconds for the whole flow (extract: 4 s) |

---

## Repository layout

```
main.py              # the Prefect flow and all six tasks
dbt_project.yml      # dbt project config
profiles.yml         # dbt → DuckDB connection (relative path, no secrets)
models/              # dbt staging, fact, and mart models + schema.yml
tests/               # dbt singular tests
plots/               # PNG output from Task 6 (committed)
DEPLOYMENTS.md       # scheduled deployment command + manual run log
requirements.txt     # pinned dependencies
.env.example         # template for the local token file
```

Not committed (in `.gitignore`): `data/`, `logs/`, `packages.duckdb`, `.env`, `.venv/`, dbt `target/`.

---

## Task 1: Extract from GitHub

Task 1 only talks to GitHub and writes JSON files; it never touches DuckDB.

**Endpoints (per repo):**

| Endpoint | How it's fetched |
|---|---|
| Commits | REST `GET /repos/{r}/commits?since=<watermark>&per_page=100` |
| Releases | REST `GET /repos/{r}/releases?per_page=100` (small, fetched in full) |
| Pull requests | GraphQL, 100 PRs per query, ordered by `UPDATED_AT DESC`; stops once a page passes the window start / watermark |
| PR reviews | GraphQL, fetched inside the same query as their PR (`reviews(first: 100)`), for every PR in the window, merged or not |

A REST path for pull requests and per-PR reviews is still in the code (`USE_GRAPHQL = False`) and was used for the REST-vs-GraphQL comparison.

**Pagination.** REST follows the `Link` header (`rel="next"`) with `per_page=100` until there's no next page. GraphQL follows `pageInfo.endCursor` until `hasNextPage` is false. Record counts are logged per endpoint per repo.

**Rate limits.**
- *Primary limit:* every REST response's `X-RateLimit-Remaining` and `X-RateLimit-Reset` headers (and GraphQL's `rateLimit { remaining resetAt }` field) feed a shared `RateLimiter`. When fewer than 50 requests/points remain, it sleeps until the reset time, before the budget reaches zero.
- *Secondary limits:* 403/429 responses honor `Retry-After`, then raise so Prefect retries.
- *Other errors:* `fetch_page` and `fetch_graphql` are Prefect tasks with `retries=3` and backoff `retry_delay_seconds=[10, 60, 300]`. Network errors, HTTP errors (including 5xx), JSON parsing errors, and GraphQL `errors` returned inside a 200 response are logged with the URL/repo and re-raised.

**Landing format.** One file per response page:

```
data/raw/<owner>__<repo>/commits/page_0001.json
data/raw/<owner>__<repo>/releases/page_0001.json
data/raw/<owner>__<repo>/graphql_pulls/page_0001.json
```

Each file is an envelope: `repo`, `endpoint`, `url`, `page`, `fetched_at`, the unmodified response body in `data`, plus `next_url` (REST) or `cursor` (GraphQL) so a resumed run knows where it was.

**Resume or start fresh.**
- No `_LOADED` marker → **resume:** keep `data/raw/`, skip any page already on disk, fetch the rest.
- `_LOADED` present → **start fresh:** delete `data/raw/`, then fetch only records updated since the `_load_state` watermark (minus a 1-day overlap).
- Half-written files: pages are written to a `.tmp` file and renamed (`os.replace`, all-or-nothing), so a crash can't leave a broken page. A page that fails to parse, or was fetched with a different URL/cursor, is simply re-fetched.

### Interrupted run and resumed run

Interrupted run (Ctrl-C during extract):

```
2026-11-04 15:25:52,207 | INFO | No data/raw yet: first run, fetching the full window.
2026-11-04 15:25:52,926 | INFO | scikit-learn/scikit-learn commits page 1: 100 records | Rate limit remaining: 4999
2026-11-04 15:25:52,977 | INFO | plotly/plotly.py commits page 1: 100 records | Rate limit remaining: 4997
2026-11-04 15:25:53,005 | INFO | dask/dask commits page 1: 100 records | Rate limit remaining: 4998
...
2026-11-04 15:25:59,787 | INFO | dask/dask commits page 7: 100 records | Rate limit remaining: 4977
2026-11-04 15:26:00,584 | INFO | scikit-learn/scikit-learn commits page 8: 100 records | Rate limit remaining: 4975
2026-11-04 15:26:00,605 | INFO | plotly/plotly.py commits page 11: 100 records | Rate limit remaining: 4974
<Ctrl-C>
```

After Ctrl-C, the fetch threads kept running briefly until the process was killed, so more pages landed on disk than the excerpt shows.

Resumed run:

```
2026-11-04 15:35:25,252 | INFO | No _LOADED marker: last run didn't finish loading. RESUMING, pages already on disk will be skipped.
2026-11-04 15:35:25,409 | INFO | dask/dask commits: 1371 records | 0 pages fetched, 14 skipped (already on disk)
2026-11-04 15:35:25,514 | INFO | dask/dask graphql_pulls: 1500 PRs, 2862 reviews | 0 pages fetched, 15 skipped (already on disk)
2026-11-04 15:35:25,527 | INFO | plotly/plotly.py commits: 2831 records | 0 pages fetched, 29 skipped (already on disk)
2026-11-04 15:35:25,573 | INFO | plotly/plotly.py graphql_pulls: 900 PRs, 1822 reviews | 0 pages fetched, 9 skipped (already on disk)
2026-11-04 15:35:25,546 | INFO | scikit-learn/scikit-learn commits: 3363 records | 0 pages fetched, 34 skipped (already on disk)
2026-11-04 15:37:12,850 | INFO | scikit-learn/scikit-learn graphql_pulls: 6400 PRs, 25833 reviews | 35 pages fetched, 29 skipped (already on disk)
2026-11-04 15:37:12,875 | INFO | [TIMING] extract total: 108s (mode: GraphQL)
2026-11-04 15:37:12,880 | INFO | API odometer: 35 requests this run
```

---

## Task 2: Load to DuckDB

Task 2 only reads files and writes DuckDB; it never calls the API.

**Raw tables**: one per endpoint, one row per record:

| Table | Natural key (`id`) |
|---|---|
| `raw_commits` | `sha` |
| `raw_pull_requests` | `number` |
| `raw_pr_reviews` | `id` |
| `raw_releases` | `id` |

Columns: `repo`, `id`, `updated_at`, `fetched_at`, `source_file`, `payload` (full record as JSON). Primary key `(repo, id)`.

GraphQL pages are split into PR records and review records using the same REST field names (`created_at`, `merged_at`, `user.login`, `user.type`, `pull_request_url`, …), so the dbt models read both sources the same way. The unmodified GraphQL response stays on disk.

**Idempotent loads.** Each table is loaded with `INSERT OR REPLACE` on `(repo, id)`, inside one transaction. Duplicates within the files (a PR that moved between pages mid-pagination) are dropped first, keeping the newest `fetched_at`. If anything fails the transaction rolls back and `_LOADED` is not created.

**Load state.** `_load_state` has one row per repo × endpoint (12 rows) with the newest `updated_at` loaded and `loaded_at`. It is written only after every file loads, and then `data/raw/_LOADED` is created.

### Running Task 2 twice on the same files

```
raw_commits: 7565 records in files | rows before: 7565 | rows after: 7565
raw_pull_requests: 8800 records in files | rows before: 8800 | rows after: 8800
raw_pr_reviews: 30517 records in files | rows before: 30517 | rows after: 30517
raw_releases: 204 records in files | rows before: 204 | rows after: 204
```

| Table | Rows after 1st load | Rows after 2nd load |
|---|---|---|
| `raw_commits` | 7,565 | 7,565 |
| `raw_pull_requests` | 8,800 | 8,800 |
| `raw_pr_reviews` | 30,517 | 30,517 |
| `raw_releases` | 204 | 204 |

### Request counts: full vs. incremental run

| Run | Total API requests | By endpoint |
|---|---|---|
| Full run | 169 | `{'commits': 77, 'releases': 4, 'graphql_pulls': 88}` |
| Incremental run | 10 | `{'commits': 3, 'releases': 4, 'graphql_pulls': 3}` |

---

## Task 3: dbt transformations and tests

`dbt build` runs inside the flow (Task 3 is the only place dbt runs). Any model or test failure makes the task, and the flow, fail. dbt's output is logged to the Prefect logger and `logs/transform.log`, and dbt's own log is saved to `logs/dbt.log`.

**Models**

| Model | Grain |
|---|---|
| `stg_commits`, `stg_pull_requests`, `stg_pr_reviews`, `stg_releases` | one row per raw record; timestamps cast to `TIMESTAMPTZ`; latest row per `(repo, id)` kept |
| `fct_pull_requests` | one row per PR created on/after 2024-01-01, with merge/close/open flags, first review, durations, staleness, approval |
| `fct_releases` | one row per published release in the window, with `days_since_previous` (lag computed before the window filter) |
| `mart_repo_monthly` | repo × month from Jan 2024 to the run month (date spine, so empty months show 0) |
| `mart_health_inputs` | one row per repo, one column per scored metric |

Raw tables are declared as dbt sources, and `schema.yml` describes every mart and column.

### Bot rule

```
is_bot = user.type = 'Bot' OR user.login LIKE '%[bot]'
```

This is applied to PR authors, reviewers, and commit authors. A commit whose author email isn't linked to a GitHub account has a null `author.login`; `is_bot` is then false. For GraphQL records, `user.type` is set to `'Bot'` when the author's `__typename` is `Bot` (GraphQL bot logins don't carry the `[bot]` suffix).

Bots are excluded from first-review time (along with the PR author's own reviews), from approving reviews, and from active-contributor counts.

### How medians treat PRs still open at run time

Open PRs are kept in `fct_pull_requests` with `is_open = true`. They are never dropped and never given a fake close date.
- `hours_to_merge` and `hours_to_close` are NULL for open PRs, so they fall out of the merge-time medians. Those medians describe merged PRs only.
- `hours_to_first_review` is NULL for any PR never reviewed (open or not), so unreviewed PRs fall out of the first-review median. They are still counted, as "not reviewed", in `pct_reviewed_within_7d`, which only considers PRs created at least 7 days before run time so very new PRs aren't penalized.
- `merge_rate` uses merged ÷ (merged + closed-unmerged), so open PRs are excluded from both sides.
- Open PRs are the denominator of `pct_open_stale`.

### Tests

- **Generic:** `unique` and `not_null` on every primary key; `relationships` from `stg_pr_reviews` to `stg_pull_requests`; `accepted_values` on PR state (`open`, `closed`) and review state (`APPROVED`, `CHANGES_REQUESTED`, `COMMENTED`, `DISMISSED`).
- **Singular:** `assert_pr_not_closed_before_created` (no PR closed or merged before it was created) and `assert_review_not_before_pr_created` (no review submitted before its PR was created).

Last full run: `PASS=37 WARN=0 ERROR=0 SKIP=0 TOTAL=37` (8 view models, 29 data tests).

---

## Task 4: Validation

Task 4 is plain Python + SQL (no dbt). It reads the landed JSON files, the raw tables, the staging models, and the marts, and raises an exception (failing the flow) if any check fails.

### Completeness checks

1. **Files → raw:** for each repo and endpoint, every distinct `(repo, id)` in `data/raw/` appears in the raw table.
2. **Raw → staging:** raw row count equals the staging row count, after the filters staging applies on purpose (PENDING reviews and draft releases are dropped).
3. **Commits every month:** every repo has commits in every complete month of the window (the current partial month is exempt).

One exception is allowed explicitly: **dask/dask had 0 commits in October 2026.** I verified on GitHub that there were no commits on `main` between 2026-09-29 and 2026-11-03, so this is real inactivity and not a pipeline bug. It is logged as a warning instead of failing.

### Outlier detection

**Cutoff:** a value is flagged if it is above **Q3 + 3 × IQR**, computed **separately for each repo** (so scikit-learn's volume doesn't set the bar for dask). It is applied to:
- time to merge (`hours_to_merge` for merged PRs, read from `fct_pull_requests`)
- weekly commits (commits per repo per week, with bot commits counted alongside to explain bursts)

**Flagged records (full run):**

```
[OUTLIER] dask/dask time to merge (hours): cutoff = Q3 + 3*IQR = 285.4 | 73 of 884 flagged (8.3%)
    number=10812 | hours_to_merge=5166.0
    number=11118 | hours_to_merge=3851.8
    number=12057 | hours_to_merge=3216.0
[OUTLIER] plotly/plotly.py time to merge (hours): cutoff = Q3 + 3*IQR = 986.5 | 53 of 471 flagged (11.3%)
    number=5232 | hours_to_merge=11797.0
    number=5311 | hours_to_merge=10237.4
    number=5262 | hours_to_merge=10234.3
[OUTLIER] scikit-learn/scikit-learn time to merge (hours): cutoff = Q3 + 3*IQR = 769.1 | 363 of 3363 flagged (10.8%)
    number=28464 | hours_to_merge=18651.3
    number=29026 | hours_to_merge=16646.3
    number=28760 | hours_to_merge=16489.8
[OUTLIER] dask/dask weekly commits: cutoff = Q3 + 3*IQR = 46.2 | 2 of 130 flagged (1.5%)
    week=2024-01-08 | commits=77.0 | bot commits: 0
    week=2024-01-15 | commits=75.0 | bot commits: 0
[OUTLIER] plotly/plotly.py weekly commits: cutoff = Q3 + 3*IQR = 93.0 | 1 of 145 flagged (0.7%)
    week=2024-10-21 | commits=98.0 | bot commits: 0
[OUTLIER] scikit-learn/scikit-learn weekly commits: cutoff = Q3 + 3*IQR = 53.0 | 1 of 149 flagged (0.7%)
    week=2025-10-06 | commits=83.0 | bot commits: 0
```

(Top 3 per repo shown for time to merge; the full top-10 lists are in `logs/validate.log`.)

**Decision: keep all flagged records.** They are real events, not errors (dbt's timeline tests already rule out impossible dates). The health model uses medians, rates, and shares that are robust to extremes, and dropping long-running PRs would make repos look faster than they really are.

### Descriptive statistics (durations in hours)

| Repo | Median first review (h) | P90 first review (h) | Median merge (h) | P90 merge (h) | Commits / week | Releases / year |
|---|---|---|---|---|---|---|
| dask/dask | 12.3 | 211.5 | 12.3 | 216.8 | 9.2 | 15.5 |
| plotly/plotly.py | 16.1 | 693.2 | 41.3 | 1130.1 | 19.0 | 10.2 |
| scikit-learn/scikit-learn | 13.1 | 275.2 | 36.6 | 837.5 | 22.7 | 5.3 |

---

## Task 5: Health model and ranking

### Metrics

Every metric is read from `mart_health_inputs`.

| Dimension | Metric | Definition | Direction |
|---|---|---|---|
| Activity | `commit_trend_pct` | Slope of monthly commits over complete months (`regr_slope`) ÷ average monthly commits, i.e. % change per month | Higher = healthier |
| Responsiveness | `pct_reviewed_within_7d` | Share of PRs (created 7+ days before run time) with a non-author, non-bot review within 168 h | Higher = healthier |
| Responsiveness | `median_hours_to_first_review` | Median hours from PR creation to first non-author, non-bot review (unreviewed PRs excluded) | Lower = healthier |
| Throughput | `merge_rate` | Merged ÷ (merged + closed-unmerged) | Higher = healthier |
| Throughput | `median_hours_to_merge` | Median hours from creation to merge, merged PRs only | Lower = healthier |
| Backlog | `pct_open_stale` | Share of currently open PRs with no update in 180+ days | Lower = healthier |
| Release cadence | `releases_per_year` | Published releases in the window ÷ (days in window ÷ 365.25) | Higher = healthier |

That is 7 metrics across 5 dimensions. Stars and forks are not used.

### Size normalization

Every scored metric is a share, ratio, median, or per-time rate, so a big project can't win just by being big. scikit-learn and dask can both have 80 % of PRs reviewed within 7 days. `commits_per_week` is reported in Task 4 but **not scored**, because it is a volume measure. The commit trend is divided by the repo's average month. A raw slope of −3 commits/month would be a ~2 % decline for scikit-learn but a much larger one for dask, so the % change per month puts them on the same scale.

### Trend component

`commit_trend_pct` measures direction of change across the whole window, not just a level. The partial current month is excluded so it can't fake a drop.

### Scoring model

1. **Standardize:** each metric is converted to a z-score across the three repos: (value − mean) ÷ std. This removes units (hours vs. shares vs. slopes) so the metrics can be combined. I chose z-scores over ranks because a rank treats a 1-hour gap and a 100-hour gap the same, while a z-score keeps the size of the gap. *Caveat:* with only three repos, a z-score can never exceed about ±1.15, and one extreme repo can pull the mean.
2. **Flip direction:** lower-is-healthier metrics are multiplied by −1, so higher is always healthier.
3. **Dimension subscores:** the average of that dimension's z-scores. Averaging first means dimensions with two metrics don't count double.
4. **Missing values:** a NULL metric is treated as average (z = 0), so it neither rewards nor punishes a repo.
5. **Weighted total:** `health_score = Σ weight × subscore`; rank 1 = highest score.

### Weights

| Dimension | Weight | Reasoning |
|---|---|---|
| Responsiveness | 0.30 | Slow or missing reviews are one of the strongest reasons new contributors give up; a community that answers PRs is one that can grow. |
| Throughput | 0.25 | Whether submitted work actually gets merged, and how fast, is the core output of a development community. |
| Activity | 0.15 | Direction of commit activity matters, but monthly commits are noisy (bursts, release crunches). |
| Backlog | 0.15 | Stale open PRs signal neglect, but some long-open PRs are deliberate (big features, RFCs). |
| Release cadence | 0.15 | Regular releases get work to users, but release frequency is partly a project policy choice, not purely health. |

### Ranking

Printed to screen, logged, and written to the `health_scores` table in `packages.duckdb`.

```
[RANKING] Health scores (z-score units, higher = healthier):
 rank                      repo  health_score  responsiveness_score  throughput_score  activity_score  backlog_score  release_cadence_score
    1                 dask/dask         0.318                 0.127             1.060          -1.154          0.245                  1.011
    2          plotly/plotly.py        -0.134                -0.890            -0.338           0.617          0.855                 -0.023
    3 scikit-learn/scikit-learn        -0.184                 0.764            -0.722           0.537         -1.100                 -0.988
```

| Rank | Repo | Health score | Responsiveness | Throughput | Activity | Backlog | Release cadence |
|---|---|---|---|---|---|---|---|
| 1 | dask/dask | 0.318 | 0.127 | 1.060 | −1.154 | 0.245 | 1.011 |
| 2 | plotly/plotly.py | −0.134 | −0.890 | −0.338 | 0.617 | 0.855 | −0.023 |
| 3 | scikit-learn/scikit-learn | −0.184 | 0.764 | −0.722 | 0.537 | −1.100 | −0.988 |

Dask ranked first on throughput and release cadence despite the weakest activity trend. Plotly and scikit-learn are only ~0.05 apart, so 2nd vs. 3rd is sensitive to the weights.

---

## Task 6: Plots

All three plots are saved to `plots/` and use one fixed color per repo (scikit-learn blue, dask orange, plotly green).

### Dimension profile

![Dimension profile](plots/dimension_profile.png)

Small-multiples bar chart: one panel per repo, ordered by final rank, with each panel titled by rank and health score.

Dask ranks first mainly on throughput and release cadence, even though it has the weakest activity trend of the three. Plotly ranks second: it has the healthiest backlog and above-average activity, but the slowest reviews. Scikit-learn ranks third despite the best responsiveness, because it has the most stale open PRs and the fewest releases relative to the other two. No repo leads every dimension, and the small gap between 2nd and 3rd means that part of the order depends on the weights.

### Monthly trends

![Monthly trends](plots/monthly_trends.png)

Six panels from `mart_repo_monthly` (commits, PRs opened, PRs merged, merge ratio, median time to first review on a log scale, active PR authors), one line per repo, January 2024 to the run month. The partial current month is drawn faded and dashed.

Scikit-learn has by far the most activity. It roughly has 100–260 PRs opened and 40–95 active authors per month, with authors rising through 2026. Its median time to first review stays steady at 10–20 hours. Its merge ratio, however, declines from about 0.85 in 2024 to about 0.45–0.5 by late 2026, so a growing share of PRs is closed without merging. Dask's commits and merges declined from January 2024 to near zero by September–October 2026, and its merge ratio hit 0 in October, even as new PRs and authors spiked. Contributions kept arriving but weren't being merged. Plotly is the most irregular: commits came in bursts (about 250 in late 2024), and review times swung from under an hour to about 200 hours.

### Relationship plot

![Relationship plot](plots/relationship.png)

Bubble chart with one bubble per repo-month (complete months): x = median time to first review (hours, log scale), y = merge ratio, bubble size = active PR authors that month, color = repo.

Scikit-learn forms a tight cluster of large bubbles. Review times are consistently 5–30 hours, but merge ratios spread from about 0.43 to 0.9. Its lowest merge ratios come in some of its busiest months. Dask and plotly have smaller bubbles and mostly high merge ratios (0.7–1.0), but their review times vary widely, from under an hour to over 300 hours. Their lowest merge ratios (dask ≈ 0.15, plotly ≈ 0.28) all fall in months with slow first reviews (over 75 hours), which suggests that in small projects, slow-review months are also low-merge months. Overall, which repo a month belongs to explains more of its position than review speed alone.

---

## Extended items

### GraphQL ingestion

Pull requests and their reviews are fetched with the GitHub GraphQL API (`fetch_graphql`, `fetch_pulls_graphql` in `main.py`): 100 PRs per query, each with up to 100 reviews, using cursor pagination (`after: $cursor`, `pageInfo.endCursor`). The 5,000-point hourly budget is tracked from the `rateLimit { cost remaining resetAt }` field. One query replaces roughly 100 REST review calls and costs about 1 point. PRs with more than 100 reviews are logged as a warning (only their first 100 reviews are fetched).

| Mode | PR + review requests | Total requests (full run) | Extract runtime |
|---|---|---|---|
| REST | ≈ 7,219 (7,125 per-PR review calls + PR pages) | 7,300 | 67 min 44 s |
| GraphQL | 88 | 169 | 198 s |

### Concurrent fetching

In `extract()`, `extract_repo.map(REPOS, watermarks)` runs one Prefect task per repo at the same time, on threads. All threads share one `RateLimiter` object per API (REST and GraphQL), protected by a `threading.Lock`:
- every request is counted and "reserves" one unit of budget under the lock;
- when the budget is low, the thread that notices sleeps *while holding the lock*, so every thread pauses until the reset.

Threads were chosen over Dask processes because the limiter has to be shared memory: separate processes would each have their own counter and could overshoot the 5,000/hour limit together.

### Scheduled deployment

Deployed to the SDS Prefect server (`uvasds-k8s-pool`) on a monthly schedule: midnight America/New_York on the 28th. The command and the log of one manually triggered run are in [DEPLOYMENTS.md](DEPLOYMENTS.md).

### API odometer

`RateLimiter` counts every request (including retries) per endpoint, resets at the start of each flow run, and logs a breakdown and the total at the end of Task 1 and at the end of the flow.

**Total requests for a full run: 169**
