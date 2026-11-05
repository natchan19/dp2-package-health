# Data Project 2 // Open Source Package Health: GitHub Data Pipeline

Released: Oct 23, 2026 | Due: Nov 02, 2026

> **Before you submit**, work through the [submission checklist](CHECKLIST.md). It lists every deliverable and what to submit in Canvas: your repository URL, and which extended items you attempted.

## Overview

In this project students will build one Prefect flow that pulls GitHub activity for three data science packages and ranks them from healthiest to least healthy development community. The project is worth **100 points**: **82** core, **8** extended, and **10** for an oral interview.

The flow must run end to end from a single entry point and contain six tasks: (1) extract from the GitHub API to JSON files, (2) load into DuckDB, (3) build and test staging, fact, and mart models with `dbt`, (4) validate the results in Python (no `dbt`), (5) model and rank, (6) plot. Task 3 is the only task that runs `dbt`. Each task is graded on its own, and each is designed to require real problem solving rather than a single library call.

Analysis window: **2024-01-01 through the time of each run.** The start date is fixed and shared by all projects; the end is open, so the window grows with every run (34 months as of October 2026). There is no end date to configure: anything GitHub returns already falls before the run.

```mermaid
flowchart LR
    api[(GitHub API)] --> t1
    subgraph flow [Prefect flow]
        direction LR
        t1["<b>1 · Extract</b><br/>4 endpoints × 3 repos<br/>data/raw/"] --> t2["<b>2 · Load</b><br/>4 raw_* tables<br/>packages.duckdb"] --> t3["<b>3 · dbt build</b><br/>4 stg, 2 fct, 2 mart<br/>+ tests"] --> t4["<b>4 · Validation</b><br/>(Python)<br/>checks, outliers,<br/>statistics"] --> t5["<b>5 · Model</b><br/>health scores<br/>+ ranking"] --> t6["<b>6 · Plot</b><br/>PNGs<br/>plots/"]
    end
    classDef box fill:#ffffff,stroke:#6b7280,color:#111827
    class api,t1,t2,t3,t4,t5,t6 box
    style flow fill:#f3f4f6,stroke:#9ca3af,color:#111827
    linkStyle default stroke:#4b5563
```

## Package selection

Students will choose one of three preassigned sets of packages. Fixed sets equalize the API workload and guarantee a spread of community sizes so the ranking has something to find.

Each set mixes one large project with two smaller ones. The sets are balanced at roughly 7,000 PRs created and 5,500 PRs merged each across the analysis window (as of October 2026).

| Set | Large (heavy pagination) | Smaller |
| --- | --- | --- |
| A | `numpy/numpy` | `networkx/networkx`, `statsmodels/statsmodels` |
| B | `scikit-learn/scikit-learn` | `dask/dask`, `plotly/plotly.py` |
| C | `matplotlib/matplotlib` | `pydata/xarray`, `lightgbm-org/LightGBM` |

Indicate your selection A, B, or C in the Canvas quiz form.

## Create your repository

Do not fork this repository. Create your own copy from the template:

1. At the top of this repository's page, click **Use this template** → **Create a new repository**.
2. Set **Owner** to your personal GitHub account and give the repository a name.
3. Under visibility, select **Private**. GitHub may preselect **Public**; change it before continuing.
4. Click **Create repository**.
5. In your new repository, go to **Settings** → **Collaborators** → **Add people** and add `nmagee`, `elaineliu05`, and `tcusick8`.
6. Clone your new repository and do all of your work there.

> **Your repository must be private.** If you created it as public, change it now: **Settings** → **General** → **Danger Zone** → **Change repository visibility** → **Private**.

## General requirements — 13 points

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Submission | All code, README, and plots are committed by the deadline in a **private** repository created from this template, with instructional staff added as collaborators (see [Create your repository](#create-your-repository)). | 1 |
| Single Prefect flow | One `@flow` orchestrates the six (6) core tasks in order; running the flow executes the whole pipeline, including `dbt build` (Task 3). The six tasks are the backbone of the flow: helper tasks (e.g. a per-request fetch with its own retries, or a task mapped over repos) and subflows are allowed to carry out the work of any of the six. Helper functions and classes may live in additional Python modules imported by the flow. | 3 |
| Execution | The flow runs to completion from a clean clone with only a GH token; experiences no unhandled exceptions. | 2 |
| Secrets | The GitHub PAT is read from an environment variable or Prefect Secret block; no token appears anywhere in the repository or its history. | 1 |
| Retries and error handling | Tasks use Prefect retries with backoff where failure is transient; HTTP and parsing errors are caught and handled with context. | 2 |
| Logging | Each task logs through the Prefect logger AND to its own log file in the project directory (dbt's own log should also be saved). | 1 |
| Code quality | Functions should be well-formed with `return`, appropriate flow control, and not unnecessarily verbose; files organized into folders (flow, dbt, plots). | 1 |
| Reproducibility | Dependencies pinned in `requirements.txt`, `Pipfile`, or `pyproject.toml`; README explains setup, run command, and expected runtime. | 1 |
| No cruft | The repository contains no database files, log files, raw API dumps, or caches. It contains no binaries, `venv` folder or virtualenv artifacts apart from dependency manifests (above) | 1 |

## How Tasks 1 and 2 fit together

Tasks 1 and 2 split the work of getting data from GitHub into DuckDB into two separate jobs:

```
GitHub API ──Task 1: Extract──▶ data/raw/*.json ──Task 2: Load──▶ packages.duckdb (raw_* tables) ──Task 3: dbt──▶ marts
```

- **Task 1 only talks to GitHub and writes files.** It never writes to DuckDB. Its job is to get every page of every endpoint onto disk, without exceeding the rate limit and without losing work if the run is interrupted.
- **Task 2 only reads files and writes to DuckDB.** It never calls the API. Its job is to load the landed files into raw tables so that re-running it never creates duplicates.

Because the raw responses stay on disk, you can fix a bug in Task 2 or any `dbt` model and rerun it without spending API quota. Add `data/` to `.gitignore`; landed data files must never be committed (see *No cruft* above).

> **A note on design**: Any task can be run in parallel using Prefect's `.map` feature. And, since you are working on 3 repositories at once, your code can theoretically work on more than one repo at a time, fetching multiple sources of data at the same time for each.

## Task 1: Extract from GitHub — 16 points

> **Build your flow** in the `main.py` module. All flow and logic should be there, unless you incorporate other modules via import.

Pull every required endpoint for all three repositories, across every page, and write each response page to disk as a JSON file. Restrict to the analysis window wherever the endpoint supports it (`since` for commits; no `until` is needed because the window runs through the present). Pull requests have no date filter: sort by `updated` descending and stop paginating once you pass the window start. Releases are small enough to fetch in full.

Example URL using `since`:

    https://api.github.com/repos/numpy/numpy/commits?since=2024-01-01T00:00:00Z&per_page=100

**Required endpoints** (per repo; `{r}` = `owner/name`):

| Endpoint | Path | Notes |
| --- | --- | --- |
| Commits | `GET /repos/{r}/commits?since=…` | |
| Pull requests | `GET /repos/{r}/pulls?state=all&sort=updated&direction=desc` | |
| PR reviews | `GET /repos/{r}/pulls/{number}/reviews` | One call per PR created in the window, merged or not (first review time). |
| Releases | `GET /repos/{r}/releases` | |

You may add other endpoints if you use them in a metric.

**Landing format.** Write one file per response page:

```
data/raw/<owner>__<repo>/<endpoint>/page_0001.json
```

Each file is a JSON object with the request metadata and the unmodified response body:

```json
{
  "repo": "numpy/numpy",
  "endpoint": "pulls",
  "url": "https://api.github.com/repos/numpy/numpy/pulls?state=all&sort=updated&direction=desc&per_page=100&page=1",
  "page": 1,
  "fetched_at": "2026-11-02T14:03:11Z",
  "data": [ ... ]
}
```

**Resume or start fresh?** Task 2 creates an empty marker file, `data/raw/_LOADED`, once everything in `data/raw/` has been loaded into DuckDB:

```python
Path("data/raw/_LOADED").touch()
```

At the start of each run, Task 1 checks for that file:

| What Task 1 finds | What it means | What Task 1 does |
| --- | --- | --- |
| No `_LOADED` file | The last run stopped before everything was loaded | **Resume:** keep the files, skip pages already on disk, fetch the rest |
| `_LOADED` file present | Everything on disk is already safe in DuckDB | **Start fresh:** delete `data/raw/`, then fetch only records updated since the `_load_state` watermark (see Task 2) |

On the very first run there is no `data/raw/` and no `_load_state`, so Task 1 fetches the full window.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Required endpoints | Every endpoint in the table above is fetched for all three repos. | 3 |
| Review calls | Reviews are fetched for every PR created in the window, merged or not. These per-PR calls multiply your request volume and are what push each set past the hourly limit. | 3 |
| Pagination | Follows the `Link` header (`rel="next"`) with `per_page=100` until no next page remains. Record counts are logged per endpoint per repo. | 3 |
| Primary rate limit | Reads `X-RateLimit-Remaining` and `X-RateLimit-Reset` on every response and sleeps until the reset time before the budget reaches zero. The 5,000 requests/hour limit cannot be raised. | 3 |
| Other HTTP errors | Handles 403/429 (secondary rate limits; honor `Retry-After`) and 5xx errors using Prefect `retries` and `retry_delay_seconds` on the appropriate task(s). | 1 |
| Landing files | Every response page is written in the format above, with exactly one file per page. | 1 |
| Resumability | If a run is interrupted, the next run sees no `_LOADED` file, keeps what is in `data/raw/`, and skips pages already on disk instead of starting over. Show this in your README with log excerpts from an interrupted run and its resumed run. Tip: interrupt your first full run partway through (Ctrl-C) and restart it; resuming costs no extra quota. Consider what happens if a crash lands while a page file is half-written: your resume logic should be able to recover from that without re-fetching what it already has (for example, by writing to a temp file and renaming it when complete, or by re-fetching only pages that fail to parse). | 2 |

## Task 2: Load to DuckDB — 9 points

Read the landed JSON files in `data/raw/` and load them into raw tables in `packages.duckdb`. `dbt` builds everything downstream from these tables in Task 3.

**Raw table design.** Create one table per endpoint (`raw_commits`, `raw_pull_requests`, `raw_pr_reviews`, and so on). Each row is **one record** (one commit, one PR, one review), not one page. Each table has a few typed key columns and the full record as JSON:

| Column | Type | Description |
| --- | --- | --- |
| `repo` | VARCHAR | `owner/name` |
| `id` | VARCHAR or BIGINT | The record's natural key (see below) |
| `updated_at` | TIMESTAMP | From the record, where it has one |
| `fetched_at` | TIMESTAMP | From the landing file |
| `source_file` | VARCHAR | Path of the landing file the row came from |
| `payload` | JSON | The complete record as returned by GitHub |

Natural keys: commits → `sha`; PRs → `number`; reviews and releases → `id`. Primary key is `(repo, id)`.

Leave the remaining fields inside `payload`. Your `dbt` staging models (Task 3) extract the fields you need, so if you later find you need another field you only change a model, not re-fetch from the API.

**Load state.** Keep a `_load_state` table with one row per repo and endpoint, recording the newest `updated_at` loaded and when the load finished. Update it only after every file in `data/raw/` has loaded, and then create the `_LOADED` marker (see *Resume or start fresh?* in Task 1). On the next run, Task 1 reads `_load_state` to set `since` and to decide where to stop paginating. Think of this table as tracking every successful action in this task, so that any hiccup does not require a full restart.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Raw tables | One table per endpoint, one row per record, with the columns above. Every `dbt` model can be rebuilt from these tables without calling the API. | 3 |
| Idempotent loads | Loads upsert on `(repo, id)` (e.g. `INSERT OR REPLACE` or `MERGE`), never blind inserts. Running Task 2 twice on the same files produces identical row counts; show both counts in the log. | 3 |
| Incremental loads | A second flow run requests only records updated since the `_load_state` watermark (review calls only for new or updated PRs), and Task 2 upserts them into the existing tables. Log the request count for a full run and an incremental run. | 3 |

## Task 3: `dbt` transformations and tests — 12 points

A `dbt` project in the repository turns raw JSON into tested staging models and marts with precalculated measures. The Prefect flow runs `dbt build` and fails if any model or test fails. This is the only place in the flow where `dbt` runs. Little cleaning is needed; the work is in the derived measures.

A `dbt` Reference is available [here](DBT-REFERENCE.md).

Suggested models (students may add more). Field names refer to the GitHub JSON in `payload` (e.g. `payload->>'created_at'`). **Run time** means `max(fetched_at)` in the raw tables, so a rebuild without new data gives the same results. Convert durations with `date_diff('second', start, end) / 3600.0` for hours or `date_diff('day', start, end)` for days.

| Model | Grain | Precalculated columns |
| --- | --- | --- |
| `stg_*` | One per raw endpoint | <ul><li>**All models:** cast timestamps with `::TIMESTAMPTZ` (GitHub returns UTC); keep the latest row per `(repo, id)` using `qualify row_number() over (partition by repo, id order by fetched_at desc) = 1`.</li><li>**Bot rule:** `is_bot = user.type = 'Bot' OR user.login LIKE '%[bot]'`. Apply it to the PR author, the reviewer, and the commit author.</li><li>`stg_commits`: `sha`, `author.login` (can be null when the commit email isn't linked to an account; `is_bot` is then false), `committed_at` from `commit.author.date`.</li><li>`stg_pull_requests`: `number`, `user.login`, `state`, `created_at`, `updated_at`, `closed_at`, `merged_at`.</li><li>`stg_pr_reviews`: `id`, `pr_number` (parse the trailing number from `pull_request_url`), `user.login`, `state`, `submitted_at`. Drop `PENDING` reviews; they have no `submitted_at`.</li><li>`stg_releases`: `id`, `tag_name`, `published_at`, `prerelease`. Drop rows where `draft` is true.</li></ul> |
| `fct_pull_requests` | One row per PR created on or after 2024-01-01 | <ul><li>`is_merged`: `merged_at IS NOT NULL`.</li><li>`is_closed_unmerged`: `state = 'closed' AND merged_at IS NULL`.</li><li>`is_open`: `state = 'open'` (open at run time).</li><li>`first_review_at`: `min(submitted_at)` from `stg_pr_reviews` for this PR, excluding reviews by the PR author and by bots.</li><li>`hours_to_first_review`: from `created_at` to `first_review_at`. NULL if never reviewed.</li><li>`reviewed_within_7d`: `hours_to_first_review <= 168`. False if never reviewed.</li><li>`hours_to_merge`: from `created_at` to `merged_at`. NULL unless merged.</li><li>`hours_to_close`: from `created_at` to `closed_at`, whether merged or not. NULL if open.</li><li>`is_stale`: `is_open AND updated_at < run time − 180 days`.</li><li>`has_approving_review`: any non-author, non-bot review with `state = 'APPROVED'`.</li></ul> |
| `fct_releases` | One row per published release on or after 2024-01-01 | <ul><li>`days_since_previous`: `date_diff('day', lag(published_at) over (partition by repo order by published_at), published_at)`. Compute the `lag` **before** filtering to the window, so the first release in the window still measures its gap to the release before it.</li><li>`is_prerelease`: `prerelease`.</li></ul> |
| `mart_repo_monthly` | Repo × month, January 2024 through the run month | <ul><li>Build the month list with `generate_series` (or a date spine) crossed with the three repos, so months with no activity show 0 instead of disappearing.</li><li>Count each event in the month it happened:<ul><li>`prs_opened`: by `date_trunc('month', created_at)`.</li><li>`prs_merged`: by `merged_at`.</li><li>`prs_closed_unmerged`: by `closed_at` where `is_closed_unmerged`.</li></ul></li><li>`merge_ratio`: `prs_merged / (prs_merged + prs_closed_unmerged)`. NULL when the denominator is 0.</li><li>`median_first_review_hours`: `median(hours_to_first_review)` of PRs opened that month (unreviewed PRs are NULL and fall out).</li><li>`median_merge_hours`: `median(hours_to_merge)` of PRs merged that month.</li><li>`commits`: count of `stg_commits` by `date_trunc('month', committed_at)`.</li><li>`active_contributors`: `count(DISTINCT login)` of non-bot PR authors who opened a PR that month.</li><li>`is_partial_month`: true for the run month.</li></ul> |
| `mart_health_inputs` | One row per repo | <ul><li>One column per metric you score in Task 5, named for the metric. Every column is a rate, share, median, or slope, never a raw count.</li><li>Examples:<ul><li>`commits_per_week`: total commits ÷ (days in window ÷ 7).</li><li>`pct_reviewed_within_7d`: `avg(reviewed_within_7d::INT)` over PRs created at least 7 days before run time.</li><li>`median_hours_to_merge`: from `fct_pull_requests`.</li><li>`commit_trend`: `regr_slope(commits, month_index)` over complete months of `mart_repo_monthly`.</li><li>`releases_per_year`: releases ÷ (days in window ÷ 365.25).</li></ul></li></ul> |

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Staging models | One staging model per raw endpoint with typed columns, deduplication, and bot flagging; the bot rule is documented. | 2 |
| Fact marts | `fct_pull_requests` and `fct_releases` built with the precalculated durations and flags above. | 3 |
| Aggregate marts | `mart_repo_monthly` and `mart_health_inputs` feed Tasks 4–6 directly; no downstream task recomputes durations in Python. | 2 |
| Open items | PRs still open at run time are kept and marked open, never dropped or given a fake close date. The README explains how medians treat them. | 1 |
| Generic tests | `unique` and `not_null` on every primary key, `relationships` from reviews to pull requests, `accepted_values` on state columns. | 1 |
| Singular tests | Custom SQL tests assert no PR closed or merged before it was created, and no review submitted before its PR was created. Results print to screen and log. | 2 |
| Documentation | `schema.yml` describes every mart and column; raw tables are declared as dbt sources. | 1 |

## Task 4: Testing and validation — 9 points

**Task 4 is written in Python and does not run `dbt`.** It runs after Task 3 and uses what Task 3 built as its input. In a Python `@task`, connect to `packages.duckdb` and query the raw tables, staging models, and marts directly with SQL (and pandas or polars if you like), and read the landed JSON files in `data/raw/`. The task confirms that nothing was lost between stages and summarizes the data before modeling. If any check fails, raise an exception so the flow fails.

Task 4 does not repeat Task 3's work. Task 3's `dbt` tests check that each model is internally correct (unique keys, valid states, dates in order). Task 4 checks the pipeline end to end, from landed files to raw tables to staging models, and describes the data.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Completeness checks | For each repo and endpoint, every distinct `(repo, id)` record in `data/raw/` appears in the raw table, and the raw table's row count matches its staging model. Every repo has commits in every complete month of the window (the current, partial month is exempt). Any mismatch fails the task. | 3 |
| Outlier detection | Scan time to merge and weekly commits for values far outside the typical range (for example, a PR open for years or a week with a burst of automated commits). State the cutoff you used, list the records it flags, and say whether you keep, cap, or drop them, and why. | 3 |
| Descriptive statistics | Per repo: median and 90th percentile time to first review and time to merge; commits per week; releases per year. Read durations from the marts (do not recompute them). Printed to screen and log. | 3 |

Medians and percentiles are required because these durations are heavily right-skewed; a mean alone earns no credit.

## Task 5: Health modeling and ranking — 14 points

Students build a composite health score from at least four metrics spanning at least three dimensions, then rank the three repos.

| Dimension | Example metrics |
| --- | --- |
| Activity | Commits per week; trend slope over the window |
| Responsiveness | Median time to first PR review; share of PRs reviewed within 7 days; share of merged PRs with an approving review |
| Throughput | PRs merged ÷ PRs opened per month; merge rate (merged ÷ closed); median time to merge |
| Backlog | Open-PR growth rate; share of open PRs with no activity in 180+ days |
| Release cadence | Releases per year; regularity (coefficient of variation of days between releases) |
| Contributor base | Active PR authors per quarter; bus factor (fewest authors accounting for 50% of merged PRs) |

Stars and forks measure popularity, not health, and do not count toward the four metrics.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Metric design | Four or more metrics across three or more dimensions, read from `mart_health_inputs`, each with a written definition and a stated direction (higher or lower is healthier). | 4 |
| Size normalization | Metrics are normalized so large projects do not win by volume alone (per-contributor rates, ratios, or ranks rather than raw counts). | 3 |
| Scoring model | Metrics are standardized (z-score, min-max, or rank) and combined with weights the student justifies in writing. | 4 |
| Trend component | At least one metric captures direction of change (for example, a regression slope over the full window), not only a level. | 2 |
| Ranking output | A ranked table with score, rank, and per-dimension subscores prints to screen and log and is written back to the database. | 1 |

## Task 6: Multi-dimensional plots — 9 points

The flow saves at least three plots as PNG to a `plots/` directory, committed to the repository. Each plot shows three or more dimensions at once.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Dimension profile | A radar chart or small-multiples bar chart showing all three repos across every scored dimension. The plot also shows your final ranking, with repos ordered from healthiest to least healthy (for example, in the legend or panel order, labeled with rank and score). | 2 |
| Trends over time | Monthly small multiples from `mart_repo_monthly` (one panel per metric, one line per repo) covering the full window. | 3 |
| Relationship plot | A scatter or bubble chart encoding at least three variables (for example, x = time to first review, y = merge rate, size = active contributors, color = repo). | 2 |
| Presentation | Titles, labeled axes with units, a consistent color per repo across all plots, and a one-paragraph interpretation of each plot in the README. | 2 |

## Extended process — 8 points

These items separate strong submissions from complete ones.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| GraphQL ingestion | Rewrite PR and review ingestion against the [**GitHub GraphQL API**](https://docs.github.com/en/graphql) with cursor pagination, tracking the 5,000-point hourly budget from the `rateLimit` field. Log request counts and runtime for REST vs. GraphQL. One GraphQL query can return 100 PRs with their first review, replacing about 100 REST calls. Done early, this cuts a full run from hours to minutes. | 3 |
| Concurrent fetching | Use Prefect task mapping or async requests to fetch repos in parallel while a shared limiter keeps total usage under the quota. | 2 |
| Scheduled deployment | A Prefect deployment with a monthly schedule (the 28th) runs the incremental flow; the `DEPLOYMENTS.md` file shows the deployment command and the log of one run you trigger manually from the Prefect UI (the first scheduled run may not occur before the due date). [Read more](DEPLOYMENTS.md). | 2 |
| API Odometer | Implement an overall tracking mechanism that tracks the total number of API requests per flow run. | 1 |

## Oral interview — 10 points

After submission, each student has a 5-minute interview about their own repository. Expect questions about specific parts of your code and the decisions behind them. You are responsible for understanding everything you submit, including any code produced with AI tools.

| Criterion | Full credit requires | Pts |
| --- | --- | --- |
| Code walkthrough | Explains how a piece of code chosen by the interviewer works. | 5 |
| Design decisions | Justifies a choice they made (for example, metric weights or outlier treatment). | 5 |

Points earned in other sections may be reduced for any component a student cannot explain.

## Point summary

| Section | Points | Score |
| --- | --- | --- |
| General requirements | 13 |  |
| Task 1: Extract from GitHub | 16 |  |
| Task 2: Load to DuckDB | 9 |  |
| Task 3: `dbt` transformations and tests | 12 |  |
| Task 4: Testing and validation | 9 |  |
| Task 5: Health modeling and ranking | 14 |  |
| Task 6: Multi-dimensional plots | 9 |  |
| Extended process | 8 |  |
| Oral interview | 10 |  |
| **Total** | **100** |  |

## Grading Notes

As discussed in class I will NOT be grading on the following:

- Speed/latency of your solution. Fast is great but unnecessary in this context.
- Optimization. It should get the job done, even if there are more refined ways to structure it.
- The final ranking itself. There is no correct order; grading is based on your metric definitions and weight justification.
- Exact record counts. The window grows with each run and GitHub data shifts over time, so your counts will not match other students' exactly. Counts must only reconcile within your own pipeline (Task 4).
- Library and style choices beyond the required tools. `requests` vs. `httpx`, pandas vs. polars, matplotlib vs. plotly, sync vs. async, and formatting are your call, as long as Prefect, DuckDB, and `dbt` are used as specified.

## Reference

[**GitHub API Documentation**](https://docs.github.com/en/rest?apiVersion=2026-03-10)
- [Commits](https://docs.github.com/en/rest/commits/commits?apiVersion=2026-03-10)
- [Pull Requests](https://docs.github.com/en/rest/pulls/pulls?apiVersion=2026-03-10)
- [PR Reviews](https://docs.github.com/en/rest/pulls/reviews?apiVersion=2026-03-10) | [Sample Code](https://github.com/uvasds-systems/ds3022/blob/main/04_apis/09_github_pr_vals.py)
- [Releases](https://docs.github.com/en/rest/releases/releases?apiVersion=2026-03-10)

Other:
- [GitHub Pagination](https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api) | [Sample Code](https://github.com/uvasds-systems/ds3022/blob/main/04_apis/05_pagination.py)
- [GitHub Ratelimits](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api) | [Sample Code](https://github.com/uvasds-systems/ds3022/blob/main/04_apis/07_github_api_limits.py)
- [GitHub GraphQL](https://docs.github.com/en/graphql/guides/forming-calls-with-graphql) | [Sample Code](https://github.com/uvasds-systems/ds3022/blob/main/04_apis/08_github_graphql_api.py)
- [GitHub GraphQL Rate Limits](https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api)
- [Prefect Documentation](https://docs.prefect.io/v3/get-started)
- [DBT Documentation](https://docs.getdbt.com/docs/introduction)
- [dbt DuckDB Adapter Setup](https://docs.getdbt.com/docs/core/connect-data-platform/duckdb-setup)


---

# My README (fpc8rb)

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
