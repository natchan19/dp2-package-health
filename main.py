# put your prefect flow here
# extended imports
from dotenv import load_dotenv
load_dotenv()   # copies GITHUB_TOKEN from .env into os.environ; does nothing if .env doesn't exist (like on the server pod)
from functools import lru_cache
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository   # EXTENDED: lets the server clone my private repo
from prefect.schedules import Cron                 # EXTENDED: the monthly schedule

import os                                   # lets Python read environment variables (where your token lives)
import json                                 # for reading/writing JSON files
import time                                 # for sleeping when the rate limit is low
import shutil                               # for deleting data/raw when starting fresh
from prefect import flow, task              # the decorators that turn functions into a Prefect flow/tasks
from prefect.cache_policies import NO_CACHE # tells Prefect never to reuse an old answer for a request
from prefect_dask.task_runners import DaskTaskRunner  # professor's import, for running tasks in parallel later (unused for now)
from pathlib import Path                    # tool for building file/folder paths
from prefect.logging import get_run_logger  # Prefect's logger (use instead of print)
import httpx                                # library for making web requests to GitHub
from datetime import datetime, timezone, timedelta     # for recording the current time in UTC

# Task 2 imports
import duckdb
import pandas as pd
import logging 

# Task 3 imports
import subprocess                           # Task 3: lets Python run a terminal command (dbt build)

# Task 6 imports
import matplotlib
matplotlib.use("Agg")                       # draw straight to PNG files, no pop-up window (needed inside Prefect tasks)
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D         # for building custom legend entries

import sys                                  # EXTENDED: lets "python main.py serve" start the deployment
import threading                            # EXTENDED: a lock so 3 threads can share one rate limiter

# Task 2 
DB_PATH = "packages.duckdb" # the database file

REPOS = ["scikit-learn/scikit-learn", "dask/dask", "plotly/plotly.py"]  # Set B
WINDOW_START = "2024-01-01T00:00:00Z"       # analysis window start (fixed by the README)
BASE = "https://api.github.com/repos"       # every endpoint URL starts with this
RAW_DIR = Path("data")/"raw"                # where all landing files go
LOADED_MARKER  = RAW_DIR/"_LOADED"           # Task 2 creates this when everything is in DuckDB

SECRET_BLOCK = "fpc8rb-pat"
GIT_URL = "https://github.com/natchan19/dp2-package-health.git"
WORK_POOL = "uvasds-k8s-pool"

# which folder goes into which table, and what the natural key is
TABLES = {
    "commits":  {"table": "raw_commits",       "key": "sha",    "id_type": "VARCHAR"},
    "pulls":    {"table": "raw_pull_requests", "key": "number", "id_type": "BIGINT"},
    "reviews":  {"table": "raw_pr_reviews",    "key": "id",     "id_type": "BIGINT"},
    "releases": {"table": "raw_releases",      "key": "id",     "id_type": "BIGINT"},
}

TEST_MODE = False                            # True = small test run. Set to False for the real full run.
MAX_PAGES = 3 if TEST_MODE else None        # max pages per endpoint while testing
MAX_REVIEW_PRS = 5 if TEST_MODE else None   # only fetch reviews for 5 PRs per repo while testing

RATE_LIMIT_BUFFER = 50                      # sleep when fewer than this many requests/points are left

# EXTENDED: GraphQL settings
USE_GRAPHQL = True                          # True = PRs + reviews via GraphQL; False = REST (for the comparison run)
GRAPHQL_URL = "https://api.github.com/graphql"
GRAPHQL_PAGE_SIZE = 100                     # PRs per query; lower to 50 if GitHub returns 502 timeouts

PR_QUERY = """
query($owner: String!, $name: String!, $cursor: String, $pageSize: Int!) {
  rateLimit { cost remaining resetAt }
  repository(owner: $owner, name: $name) {
    pullRequests(first: $pageSize, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number
        state
        createdAt
        updatedAt
        closedAt
        mergedAt
        author { __typename login }
        reviews(first: 100) {
          pageInfo { hasNextPage }
          nodes { databaseId state submittedAt author { __typename login } }
        }
      }
    }
  }
}
"""


class RateLimiter:
    """EXTENDED: one shared budget for ALL threads, plus the API odometer.
    GitHub's limit is per token, not per repo, so 3 repos fetched at once must share one counter."""

    def __init__(self, name, buffer):
        self.name = name
        self.buffer = buffer
        self.remaining = None               # unknown until the first response
        self.reset = 0
        self.counts = {}                    # odometer: requests per endpoint
        self.lock = threading.Lock()        # only one thread at a time may read/change the numbers above

    def start_run(self):
        """Zero the odometer at the start of each flow run (a served deployment reuses the same process)."""
        with self.lock:
            self.counts = {}

    def before_request(self, label, logger):
        """Call BEFORE every request: count it, and sleep if the budget is almost gone."""
        with self.lock:
            self.counts[label] = self.counts.get(label, 0) + 1
            if self.remaining is not None and self.remaining < self.buffer:
                wait = max(self.reset - time.time(), 0) + 5
                logger.warning(f"{self.name} budget low ({self.remaining} left). All threads sleeping {wait:.0f}s until reset")
                time.sleep(wait)            # sleeping while holding the lock pauses EVERY thread, not just this one
                self.remaining = None
            elif self.remaining is not None:
                self.remaining -= 1         # reserve this request so other threads see the lower number right away

    def after_response(self, remaining, reset):
        """Call after EVERY response with GitHub's latest numbers."""
        with self.lock:
            self.remaining = remaining
            self.reset = reset

    def total(self):
        with self.lock:
            return sum(self.counts.values())


REST_LIMITER = RateLimiter("REST", RATE_LIMIT_BUFFER)          # REST: 5,000 requests/hour
GRAPHQL_LIMITER = RateLimiter("GraphQL", RATE_LIMIT_BUFFER)    # GraphQL: separate 5,000 points/hour


def start_file_log(name):
    """Copy everything Prefect's task logger says into logs/<name>.log"""
    Path("logs").mkdir(exist_ok=True)
    handler = logging.FileHandler(f"logs/{name}.log")
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    logging.getLogger("prefect.task_runs").addHandler(handler)
    return handler


def stop_file_log(handler):
    """Stop writing to that file (so the next task gets its own file)"""
    logging.getLogger("prefect.task_runs").removeHandler(handler)
    handler.close()


def handle_slow_down(response, logger):
    """403/429: honor Retry-After (secondary rate limit). Any error: log it with context and raise so Prefect retries."""
    if response.status_code in (403, 429):
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            logger.warning(f"Secondary rate limit. Waiting {retry_after}s (Retry-After)")
            time.sleep(int(retry_after))
    if response.status_code >= 400:
        logger.error(f"HTTP {response.status_code} on {response.request.url}: {response.text[:200]}")
        response.raise_for_status()

@lru_cache(maxsize=1)                       # load the token once, not on every request
def get_token():
    """Laptop: GITHUB_TOKEN env var. Server pod: no env var exists, so read the Prefect Secret block."""
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        return token
    return Secret.load(SECRET_BLOCK).get()

@task(retries=3, retry_delay_seconds=[10, 60, 300], cache_policy=NO_CACHE)
def fetch_page(url, label):
    """Fetch ONE REST page. Counts it on the odometer and respects the shared rate limit."""
    logger = get_run_logger()
    headers = {"Authorization": f"Bearer {get_token()}"}  # read here so it's never passed around or logged

    REST_LIMITER.before_request(label, logger)
    try:
        response = httpx.get(url, headers=headers, timeout=30)
    except httpx.RequestError as e:
        logger.error(f"Network error on {url}: {e}")
        raise

    remaining = int(response.headers.get("X-RateLimit-Remaining", RATE_LIMIT_BUFFER))
    reset = int(response.headers.get("X-RateLimit-Reset", 0))
    REST_LIMITER.after_response(remaining, reset)  # read the headers on EVERY response (if 0, the retry sleeps until reset)
    handle_slow_down(response, logger)

    try:
        data = response.json()
    except ValueError as e:
        logger.error(f"Could not parse JSON from {url}: {e}")
        raise

    return {
        "data": data,
        "next_url": response.links.get("next", {}).get("url"),  # None if this is the last page
        "remaining": remaining,
    }


@task(retries=3, retry_delay_seconds=[10, 60, 300], cache_policy=NO_CACHE)
def fetch_graphql(owner, name, cursor):
    """EXTENDED: one GraphQL query = up to 100 PRs WITH their reviews (replaces ~100 REST calls)."""
    logger = get_run_logger()
    headers = {"Authorization": f"Bearer {get_token()}"}
    variables = {"owner": owner, "name": name, "cursor": cursor, "pageSize": GRAPHQL_PAGE_SIZE}

    GRAPHQL_LIMITER.before_request("graphql_pulls", logger)
    try:
        response = httpx.post(GRAPHQL_URL, headers=headers,
                              json={"query": PR_QUERY, "variables": variables}, timeout=60)
    except httpx.RequestError as e:
        logger.error(f"Network error on GraphQL {owner}/{name}: {e}")
        raise
    handle_slow_down(response, logger)

    try:
        body = response.json()
    except ValueError as e:
        logger.error(f"Could not parse GraphQL JSON for {owner}/{name}: {e}")
        raise
    if body.get("errors"):                  # GraphQL reports problems INSIDE a 200 response, so check explicitly
        logger.error(f"GraphQL errors for {owner}/{name} cursor={cursor}: {body['errors']}")
        raise RuntimeError("GraphQL query returned errors")

    limit = body["data"]["rateLimit"]       # GraphQL's budget comes in the body, not the headers
    reset = datetime.fromisoformat(limit["resetAt"].replace("Z", "+00:00")).timestamp()
    GRAPHQL_LIMITER.after_response(limit["remaining"], reset)
    return body


def read_saved_page(file_path, expected_url):
    """resume: if this page is already on disk, readable, AND from the same request, return it. Otherwise None."""
    if not file_path.exists():
        return None
    try:
        saved = json.loads(file_path.read_text())  # a half-written file will fail here...
    except (ValueError, OSError):
        return None                         # ...so we just re-fetch that one page
    if (
        saved.get("url") == expected_url
        and isinstance(saved.get("data"), list)
        and "next_url" in saved
    ):
        return saved
    return None


def read_saved_graphql_page(file_path, cursor):
    """EXTENDED resume: reuse a saved GraphQL page only if it's readable AND was fetched with the same cursor."""
    if not file_path.exists():
        return None
    try:
        saved = json.loads(file_path.read_text())
    except (ValueError, OSError):
        return None
    if saved.get("cursor") == cursor and isinstance(saved.get("data"), dict) and "data" in saved["data"]:
        return saved
    return None


def write_page(file_path, envelope):
    """resume: write to a temp file first, then rename. A crash mid-write never leaves a broken page_XXXX.json."""
    tmp_path = file_path.with_suffix(".tmp")
    with open(tmp_path, "w") as f:
        json.dump(envelope, f)
    os.replace(tmp_path, file_path)         # rename is all-or-nothing


def fetch_endpoint(repo, endpoint, url, logger, stop_before=None, subfolder=None, verbose=True):
    """Fetch every page of one REST endpoint for one repo and save each page as a file."""
    folder = RAW_DIR/repo.replace("/", "__")/endpoint
    if subfolder:
        folder = folder/subfolder
    folder.mkdir(parents=True, exist_ok=True)

    page = 1
    total_records = 0
    pages_fetched = 0
    pages_skipped = 0

    while url:
        file_path = folder / f"page_{page:04d}.json"
        saved = read_saved_page(file_path, url)

        if saved is not None:
            data = saved["data"]
            next_url = saved["next_url"]
            pages_skipped += 1
        else:
            result = fetch_page(url, endpoint)   # tell the odometer which endpoint this is
            data = result["data"]
            next_url = result["next_url"]
            pages_fetched += 1
            if verbose:
                logger.info(f"{repo} {endpoint} page {page}: {len(data)} records | Rate limit remaining: {result['remaining']}")
            envelope = {
                "repo": repo,
                "endpoint": endpoint,
                "url": url,
                "page": page,
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "next_url": next_url,
                "data": data,
            }
            write_page(file_path, envelope)

        total_records += len(data)

        if stop_before and data and data[-1]["updated_at"] < stop_before:
            if verbose:
                logger.info(f"{repo} {endpoint}: passed {stop_before}, stopping")
            break

        if MAX_PAGES and page >= MAX_PAGES:
            break

        url = next_url
        page += 1

    if verbose:
        logger.info(f"{repo} {endpoint}: {total_records} records | {pages_fetched} pages fetched, {pages_skipped} skipped (already on disk)")
    return total_records


def fetch_pulls_graphql(repo, logger, stop_before):
    """EXTENDED: page through PRs (newest-updated first) with cursors. Each page also carries every PR's reviews."""
    owner, name = repo.split("/")
    folder = RAW_DIR/repo.replace("/", "__")/"graphql_pulls"
    folder.mkdir(parents=True, exist_ok=True)

    cursor, page = None, 1
    n_prs = n_reviews = truncated = fetched = skipped = 0
    while True:
        file_path = folder/f"page_{page:04d}.json"
        saved = read_saved_graphql_page(file_path, cursor)
        if saved is not None:
            body = saved["data"]
            skipped += 1
        else:
            body = fetch_graphql(owner, name, cursor)
            fetched += 1
            write_page(file_path, {
                "repo": repo,
                "endpoint": "graphql_pulls",
                "url": GRAPHQL_URL,
                "page": page,
                "cursor": cursor,           # GraphQL has no page numbers; the cursor says which page this was
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "data": body,               # unmodified GraphQL response
            })

        prs = body["data"]["repository"]["pullRequests"]
        nodes = prs["nodes"]
        n_prs += len(nodes)
        n_reviews += sum(len(pr["reviews"]["nodes"]) for pr in nodes)
        truncated += sum(pr["reviews"]["pageInfo"]["hasNextPage"] for pr in nodes)

        if nodes and nodes[-1]["updatedAt"] < stop_before:   # same stop rule as REST
            logger.info(f"{repo} graphql_pulls: passed {stop_before}, stopping")
            break
        if MAX_PAGES and page >= MAX_PAGES:
            break
        if not prs["pageInfo"]["hasNextPage"]:
            break
        cursor = prs["pageInfo"]["endCursor"]   # cursor pagination: "give me the page after this one"
        page += 1

    logger.info(f"{repo} graphql_pulls: {n_prs} PRs, {n_reviews} reviews | {fetched} pages fetched, {skipped} skipped (already on disk)")
    if truncated:
        logger.warning(f"{repo}: {truncated} PRs have more than 100 reviews; only their first 100 were fetched")
    return n_prs, n_reviews


def pr_numbers_in_window(repo):
    """reviews (REST mode): read the saved PR files and return every PR number CREATED since the window start."""
    folder = RAW_DIR/repo.replace("/", "__")/"pulls"
    numbers = set()
    for file_path in sorted(folder.glob("page_*.json")):
        envelope = json.loads(file_path.read_text())
        for pr in envelope["data"]:
            if pr["created_at"] >= WINDOW_START:
                numbers.add(pr["number"])
    return sorted(numbers)


def fetch_reviews_rest(repo, logger):
    """REST mode: one reviews call per PR created in the window. MUST run after pulls (reads the pull files)."""
    pr_numbers = pr_numbers_in_window(repo)
    if MAX_REVIEW_PRS:
        pr_numbers = pr_numbers[:MAX_REVIEW_PRS]
    logger.info(f"{repo} reviews: fetching for {len(pr_numbers)} PRs created since {WINDOW_START}")

    total_reviews = 0
    for i, number in enumerate(pr_numbers, start=1):
        review_url = f"{BASE}/{repo}/pulls/{number}/reviews?per_page=100"
        total_reviews += fetch_endpoint(repo, "reviews", review_url, logger, subfolder=f"pr_{number}", verbose=False)
        if i % 100 == 0:
            logger.info(f"{repo} reviews: {i}/{len(pr_numbers)} PRs done | REST odometer: {REST_LIMITER.total()}")
    logger.info(f"{repo} reviews: {total_reviews} records across {len(pr_numbers)} PRs")
    return total_reviews


def run_sql(con, query, params=None):
    """Execute SQL and consume its result."""
    if params is None:
        return con.execute(query).fetchall()
    return con.execute(query, params).fetchall()


def get_watermark(repo, endpoint):
    """Get the last loaded date, with a 1-day overlap."""
    if not Path(DB_PATH).exists():
        return WINDOW_START

    with duckdb.connect(DB_PATH) as con:
        try:
            rows = run_sql(con,
                "SELECT max_updated_at FROM _load_state WHERE repo = ? AND endpoint = ?",
                [repo, endpoint],
            )
        except duckdb.CatalogException:
            return WINDOW_START

    row = rows[0] if rows else None
    if row is None or row[0] is None:
        return WINDOW_START

    watermark = row[0] - timedelta(days=1)
    return max(watermark.strftime("%Y-%m-%dT%H:%M:%SZ"), WINDOW_START)


@task(cache_policy=NO_CACHE)
def extract_repo(repo, watermarks):
    """EXTENDED (concurrency): everything for ONE repo. extract() runs 3 of these at the same time."""
    logger = get_run_logger()
    summary = {"repo": repo}

    urls = {
        "commits": f"{BASE}/{repo}/commits?since={watermarks['commits']}&per_page=100",
        "releases": f"{BASE}/{repo}/releases?per_page=100",
    }
    for endpoint, url in urls.items():
        summary[endpoint] = fetch_endpoint(repo, endpoint, url, logger)

    start = time.perf_counter()
    if USE_GRAPHQL:
        summary["pulls"], summary["reviews"] = fetch_pulls_graphql(repo, logger, watermarks["pulls"])
    else:
        pulls_url = f"{BASE}/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=100"
        summary["pulls"] = fetch_endpoint(repo, "pulls", pulls_url, logger, stop_before=watermarks["pulls"])
        summary["reviews"] = fetch_reviews_rest(repo, logger)
    logger.info(f"[TIMING] {repo} PRs + reviews via {'GraphQL' if USE_GRAPHQL else 'REST'}: {time.perf_counter() - start:.0f}s")
    return summary


@task                                       # Task 1
def extract():
    logger = get_run_logger()
    log_handler = start_file_log("extract")
    try:
        REST_LIMITER.start_run()            # odometer starts at 0 for THIS flow run
        GRAPHQL_LIMITER.start_run()

        # resume: decide whether to resume or start fresh
        if LOADED_MARKER.exists():
            logger.info("Found _LOADED: everything on disk is already in DuckDB. Deleting data/raw and starting fresh.")
            shutil.rmtree(RAW_DIR)
        elif RAW_DIR.exists():
            logger.info("No _LOADED marker: last run didn't finish loading. RESUMING, pages already on disk will be skipped.")
        else:
            logger.info("No data/raw yet: first run, fetching the full window.")

        # read the watermarks ONCE, before the threads start (one DuckDB connection at a time)
        watermarks = [{"commits": get_watermark(r, "commits"), "pulls": get_watermark(r, "pulls")} for r in REPOS]

        start = time.perf_counter()
        futures = extract_repo.map(REPOS, watermarks)   # EXTENDED: one thread per repo, all running at the same time
        results = [f.result() for f in futures]         # wait for all 3; raises if any repo failed

        for r in results:
            logger.info(f"{r['repo']} records: commits={r['commits']} pulls={r['pulls']} "
                        f"reviews={r['reviews']} releases={r['releases']}")
        logger.info(f"[TIMING] extract total: {time.perf_counter() - start:.0f}s (mode: {'GraphQL' if USE_GRAPHQL else 'REST'})")
        logger.info(f"API odometer by endpoint: {REST_LIMITER.counts | GRAPHQL_LIMITER.counts}")
        logger.info(f"API odometer: {REST_LIMITER.total() + GRAPHQL_LIMITER.total()} requests this run")
        return results
    finally:
        stop_file_log(log_handler)

# Task 2
def get_updated_at(endpoint, record):
    """Pick the 'updated_at' timestamp for each kind of record (only PRs actually have an updated_at field)."""
    if endpoint == "pulls":
        return record.get("updated_at")
    if endpoint == "commits":
        return record["commit"]["committer"]["date"]  # when the commit landed (matches how ?since= filters commits)
    if endpoint == "reviews":
        return record.get("submitted_at")   # PENDING reviews have none, so None is fine
    if endpoint == "releases":
        return record.get("published_at")   # drafts have none, so None is fine
    return None


def graphql_user(author):
    """GraphQL author -> REST-style user. Deleted accounts come back null; REST calls them 'ghost'."""
    if author is None:
        return {"login": "ghost", "type": "User"}
    return {"login": author["login"], "type": "Bot" if author["__typename"] == "Bot" else "User"}


def graphql_pr_to_rest(node):
    """Rename GraphQL PR fields to the REST names my dbt staging models already read."""
    return {
        "number": node["number"],
        "state": "open" if node["state"] == "OPEN" else "closed",  # REST has no 'merged' state; merged_at shows it
        "created_at": node["createdAt"],
        "updated_at": node["updatedAt"],
        "closed_at": node["closedAt"],
        "merged_at": node["mergedAt"],
        "user": graphql_user(node["author"]),
        "graphql_state": node["state"],     # keep GraphQL's original value too
        "source_api": "graphql",
    }


def graphql_review_to_rest(review, repo, pr_number):
    """Rename GraphQL review fields to REST names (staging parses pr_number from pull_request_url)."""
    return {
        "id": review["databaseId"],         # databaseId = the same numeric id REST uses
        "pull_request_url": f"https://api.github.com/repos/{repo}/pulls/{pr_number}",
        "user": graphql_user(review["author"]),
        "state": review["state"],
        "submitted_at": review["submittedAt"],
        "source_api": "graphql",
    }


def iter_landed(endpoint):
    """Yield (file_path, envelope, record) for every landed record of one endpoint, from REST OR GraphQL files."""
    if endpoint in ("pulls", "reviews"):
        for file_path in sorted(RAW_DIR.glob("*/graphql_pulls/page_*.json")):
            envelope = json.loads(file_path.read_text())
            for node in envelope["data"]["data"]["repository"]["pullRequests"]["nodes"]:
                if endpoint == "pulls":
                    yield file_path, envelope, graphql_pr_to_rest(node)
                else:
                    for review in node["reviews"]["nodes"]:
                        yield file_path, envelope, graphql_review_to_rest(review, envelope["repo"], node["number"])
    for file_path in sorted(RAW_DIR.glob(f"*/{endpoint}/**/page_*.json")):
        envelope = json.loads(file_path.read_text())
        for record in envelope["data"]:
            yield file_path, envelope, record


def read_landed_records(endpoint, key):
    """Read every landing file for one endpoint (all 3 repos) and turn it into one row per RECORD."""
    rows = []
    for file_path, envelope, record in iter_landed(endpoint):
        rows.append({
            "repo": envelope["repo"],
            "id": record[key],
            "updated_at": get_updated_at(endpoint, record),
            "fetched_at": envelope["fetched_at"],
            "source_file": str(file_path),
            "payload": json.dumps(record),
        })
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["updated_at"] = pd.to_datetime(df["updated_at"], utc=True).dt.tz_localize(None)
    df["fetched_at"] = pd.to_datetime(df["fetched_at"], utc=True).dt.tz_localize(None)
    df = df.sort_values("fetched_at").drop_duplicates(subset=["repo", "id"], keep="last")
    return df



# Task 2: Load GitHub data into DuckDB
@task
def load():
    logger = get_run_logger()
    log_handler = start_file_log("load")
    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    try:
        with duckdb.connect(DB_PATH) as con:

            # Start transaction: all changes succeed together
            run_sql(con, "BEGIN TRANSACTION")

            try:
                # STEP 1: Create and populate the four raw tables
                for endpoint, info in TABLES.items():
                    table = info["table"]

                    run_sql(con, f"""
                        CREATE TABLE IF NOT EXISTS {table} (
                            repo        VARCHAR,
                            id          {info['id_type']},
                            updated_at  TIMESTAMP,
                            fetched_at  TIMESTAMP,
                            source_file VARCHAR,
                            payload     JSON,
                            PRIMARY KEY (repo, id)
                        )
                    """)

                    # Read downloaded JSON files
                    df = read_landed_records(endpoint, info["key"])

                    before = run_sql(con, f"SELECT COUNT(*) FROM {table}")[0][0]  # CHANGED: [0][0] = first row, first column

                    if not df.empty:
                        con.register("incoming", df)
                        try:
                            # Insert new records or update existing ones
                            run_sql(con, f"""
                                INSERT OR REPLACE INTO {table}
                                SELECT repo, id, updated_at, fetched_at, source_file, payload::JSON
                                FROM incoming
                            """)
                        finally:
                            con.unregister("incoming")

                    after = run_sql(con, f"SELECT COUNT(*) FROM {table}")[0][0]

                    logger.info(
                        f"{table}: {len(df)} records in files | "
                        f"rows before: {before} | rows after: {after}"
                    )

                # STEP 2: Create the load-state table
                run_sql(con, """
                    CREATE TABLE IF NOT EXISTS _load_state (
                        repo           VARCHAR,
                        endpoint       VARCHAR,
                        max_updated_at TIMESTAMP,
                        loaded_at      TIMESTAMP,
                        PRIMARY KEY (repo, endpoint)
                    )
                """)

                # STEP 3: Save latest timestamp for each endpoint
                for endpoint, info in TABLES.items():
                    run_sql(con, f"""
                        INSERT OR REPLACE INTO _load_state
                        SELECT repo, ?, MAX(updated_at), ?
                        FROM {info['table']}
                        GROUP BY repo
                    """, [endpoint, loaded_at])

                # STEP 4: Ensure all 12 repo/endpoint rows exist (3 repos x 4 endpoints)
                for repo in REPOS:
                    for endpoint in TABLES:
                        run_sql(con, """
                            INSERT INTO _load_state
                            SELECT ?, ?, NULL, ?
                            WHERE NOT EXISTS (
                                SELECT 1 FROM _load_state WHERE repo = ? AND endpoint = ?
                            )
                        """, [repo, endpoint, loaded_at, repo, endpoint])

                # STEP 5: Log the load-state records
                state = run_sql(con, "SELECT * FROM _load_state ORDER BY repo, endpoint")
                for row in state:
                    logger.info(f"_load_state: {row}")
                logger.info(f"Load-state entries: {len(state)} (expected: {len(REPOS) * len(TABLES)})")

                # STEP 6: Commit all database changes
                run_sql(con, "COMMIT")
                logger.info("DuckDB transaction committed")

            except Exception:
                # Undo database changes if anything fails
                run_sql(con, "ROLLBACK")
                logger.error("DuckDB transaction rolled back")
                raise

        # Only mark as loaded AFTER the transaction succeeds
        LOADED_MARKER.touch()
        logger.info("Created data/raw/_LOADED")

    finally:
        # Close log file even if Task 2 fails
        stop_file_log(log_handler)


# Task 3: dbt build
@task                                       # no retries: a failed dbt test is a real problem, not a network blip
def transform():
    """Run dbt build (all models + tests). Fail the flow if anything fails."""
    logger = get_run_logger()
    log_handler = start_file_log("transform")

    try:
        result = subprocess.run(
            ["dbt", "build", "--profiles-dir", "."],   # use the profiles.yml in the repo (the pod has no ~/.dbt)
            cwd=Path(__file__).parent,      # run it from the project folder, where dbt_project.yml lives
            capture_output=True,            # grab dbt's output so I can log it
            text=True,                      # give me that output as normal text
        )

        for line in result.stdout.splitlines():  # copy every line dbt printed into my logs
            logger.info(line)

        if result.returncode != 0:          # 0 = success; anything else = a model or test failed
            for line in result.stderr.splitlines():
                logger.error(line)
            logger.error(f"dbt build FAILED (exit code {result.returncode}). See logs/transform.log and logs/dbt.log")
            raise RuntimeError("dbt build failed")  # raising makes Prefect mark the flow as failed

        logger.info("dbt build passed: all models built and all tests passed")
    finally:
        stop_file_log(log_handler)          # close the log file even if dbt failed

# Task 4: validation (Python only, no dbt)

# endpoint -> (staging model, the filter that staging applies on purpose)
STAGING = {
    "commits":  ("stg_commits",       None),
    "pulls":    ("stg_pull_requests", None),
    "reviews":  ("stg_pr_reviews",    "(payload->>'state') != 'PENDING'"),     # staging drops PENDING
    "releases": ("stg_releases",      "(payload->>'draft')::BOOLEAN IS FALSE"), # staging drops drafts
}

# Months with 0 commits that I verified by hand on GitHub (not a pipeline bug).
# dask/dask: GitHub API on 2026-11-03 shows no commits on main between 2026-09-29 and 2026-11-03.
VERIFIED_EMPTY_MONTHS = {
    ("dask/dask", "2026-10-01")
}


def check_completeness(con, logger):
    """A: files -> raw, B: raw -> staging, C: commits every complete month. Returns a list of problems."""
    problems = []

    for endpoint, info in TABLES.items():
        table = info["table"]
        stg, keep_filter = STAGING[endpoint]
        files_df = read_landed_records(endpoint, info["key"])  # reuse Task 2's file reader

        for repo in REPOS:
            # ---- A: every (repo, id) in the files is in the raw table ----
            file_ids = set(files_df.loc[files_df["repo"] == repo, "id"]) if not files_df.empty else set()
            raw_ids = {row[0] for row in run_sql(con, f"SELECT id FROM {table} WHERE repo = ?", [repo])}
            missing = file_ids - raw_ids     # in the files but not in DuckDB
            logger.info(f"[A] {repo} {endpoint}: {len(file_ids)} ids in files | {len(raw_ids)} in {table} | {len(missing)} missing")
            if missing:
                problems.append(f"{repo} {endpoint}: {len(missing)} file records missing from {table}, e.g. {list(missing)[:3]}")

            # ---- B: raw row count (after staging's own filter) == staging row count ----
            extra = f"AND {keep_filter}" if keep_filter else ""
            raw_n = run_sql(con, f"SELECT COUNT(*) FROM {table} WHERE repo = ? {extra}", [repo])[0][0]
            stg_n = run_sql(con, f"SELECT COUNT(*) FROM {stg} WHERE repo = ?", [repo])[0][0]
            logger.info(f"[B] {repo} {endpoint}: {raw_n} raw rows | {stg_n} rows in {stg}")
            if raw_n != stg_n:
                problems.append(f"{repo} {endpoint}: raw has {raw_n} rows but {stg} has {stg_n}")

    # ---- C: every repo has commits in every COMPLETE month ----
    empty_months = run_sql(con, """
        SELECT repo, month FROM mart_repo_monthly
        WHERE NOT is_partial_month AND commits = 0
        ORDER BY repo, month
    """)
    for repo, month in empty_months:
        if (repo, str(month)) in VERIFIED_EMPTY_MONTHS:
            logger.warning(f"[C] {repo}: 0 commits in {month}, verified on GitHub, allowed")
        else:
            problems.append(f"{repo}: 0 commits in {month}")

    return problems

def log_outliers(df, value_col, id_col, what, logger, show=10):
    """Flag values above Q3 + 3*IQR, separately for each repo. Log the cutoff and the worst offenders."""
    for repo, g in df.groupby("repo"):
        q1, q3 = g[value_col].quantile([0.25, 0.75])
        cutoff = q3 + 3 * (q3 - q1)
        flagged = g[g[value_col] > cutoff].sort_values(value_col, ascending=False)
        logger.info(f"[OUTLIER] {repo} {what}: cutoff = Q3 + 3*IQR = {cutoff:.1f} | "
                    f"{len(flagged)} of {len(g)} flagged ({len(flagged) / len(g):.1%})")
        for _, row in flagged.head(show).iterrows():   # list the most extreme ones
            extra = f" | bot commits: {row['bot_commits']}" if "bot_commits" in row else ""
            logger.info(f"    {id_col}={row[id_col]} | {value_col}={row[value_col]:.1f}{extra}")


def find_outliers(con, logger):
    """Task 4 part 2: scan time to merge and weekly commits for extreme values."""
    # time to merge: read the duration from the fact table (Task 3 computed it, I don't recompute it)
    merge = con.execute("""
        SELECT repo, number, hours_to_merge
        FROM fct_pull_requests
        WHERE is_merged
    """).df()
    log_outliers(merge, "hours_to_merge", "number", "time to merge (hours)", logger)

    # weekly commits: count commits per repo per week (also count bot commits to explain bursts)
    weekly = con.execute("""
        SELECT repo,
               date_trunc('week', committed_at)::DATE AS week,
               count(*)                               AS commits,
               count(*) FILTER (WHERE is_bot)         AS bot_commits
        FROM stg_commits
        WHERE committed_at >= '2024-01-01'
        GROUP BY repo, week
    """).df()
    log_outliers(weekly, "commits", "week", "weekly commits", logger)

    logger.info("[OUTLIER] Decision: KEEP all flagged records. They are real events, not errors "
                "(dbt timeline tests already rule out impossible dates), Task 5 uses medians and rates "
                "that are robust to extremes, and dropping slow PRs would make repos look faster than they are.")

def describe_data(con, logger):
    """Task 4 part 3: per-repo medians and 90th percentiles, read from the marts (no recomputing durations)."""
    stats = con.execute("""
        SELECT
            f.repo,
            median(f.hours_to_first_review)             AS median_first_review_h,
            quantile_cont(f.hours_to_first_review, 0.9) AS p90_first_review_h,
            median(f.hours_to_merge)                    AS median_merge_h,
            quantile_cont(f.hours_to_merge, 0.9)        AS p90_merge_h,
            h.commits_per_week,
            h.releases_per_year
        FROM fct_pull_requests f
        JOIN mart_health_inputs h ON f.repo = h.repo
        GROUP BY f.repo, h.commits_per_week, h.releases_per_year
        ORDER BY f.repo
    """).df()

    logger.info("[STATS] Per-repo descriptive statistics (durations in hours):")
    for line in stats.round(1).to_string(index=False).splitlines():   # print the table line by line into the log
        logger.info("    " + line)
    return stats

@task
def validate():
    logger = get_run_logger()
    log_handler = start_file_log("validate")
    try:
        with duckdb.connect(DB_PATH, read_only=True) as con:
            problems = check_completeness(con, logger)   # Part 1
            find_outliers(con, logger)                   # Part 2
            describe_data(con, logger)                   # Part 3

        if problems:
            for p in problems:
                logger.error(f"COMPLETENESS FAIL: {p}")
            raise ValueError(f"{len(problems)} completeness check(s) failed")
        logger.info("All completeness checks passed")
    finally:
        stop_file_log(log_handler)

# Task 5: health modeling and ranking

# column in mart_health_inputs -> (dimension, higher_is_better)
HEALTH_METRICS = {
    "commit_trend_pct":             ("activity",        True),   # trend metric
    "pct_reviewed_within_7d":       ("responsiveness",  True),
    "median_hours_to_first_review": ("responsiveness",  False),
    "merge_rate":                   ("throughput",      True),
    "median_hours_to_merge":        ("throughput",      False),
    "pct_open_stale":               ("backlog",         False),
    "releases_per_year":            ("release_cadence", True),
}

# dimension -> weight (must add up to 1.0)
WEIGHTS = {
    "responsiveness":  0.30,
    "throughput":      0.25,
    "activity":        0.15,
    "backlog":         0.15,
    "release_cadence": 0.15,
}


def zscore(col):
    """How many standard deviations each repo is above/below the average of the 3 repos."""
    std = col.std()
    if pd.isna(std) or std == 0:            # all repos equal: nobody gains or loses points
        return col * 0.0
    return (col - col.mean()) / std


@task
def model():
    logger = get_run_logger()
    log_handler = start_file_log("model")
    try:
        assert abs(sum(WEIGHTS.values()) - 1.0) < 1e-9, "WEIGHTS must add up to 1"

        with duckdb.connect(DB_PATH) as con:            # not read_only: we write the ranking back
            inputs = con.execute("SELECT * FROM mart_health_inputs").df()

            missing = [m for m in HEALTH_METRICS if m not in inputs.columns]
            if missing:
                raise ValueError(f"mart_health_inputs is missing columns: {missing}")

            scores = inputs[["repo"]].copy()

            # 1) standardize every metric; flip "lower is better" so higher always = healthier
            for metric, (dim, higher_is_better) in HEALTH_METRICS.items():
                z = zscore(inputs[metric].astype(float)).fillna(0)   # missing value -> treated as average
                scores[f"z_{metric}"] = z if higher_is_better else -z

            # 2) dimension subscore = average of that dimension's metrics
            for dim in WEIGHTS:
                cols = [f"z_{m}" for m, (d, _) in HEALTH_METRICS.items() if d == dim]
                scores[f"{dim}_score"] = scores[cols].mean(axis=1)

            # 3) weighted total, then rank (1 = healthiest)
            scores["health_score"] = sum(w * scores[f"{d}_score"] for d, w in WEIGHTS.items())
            scores["rank"] = scores["health_score"].rank(ascending=False, method="min").astype(int)
            scores = scores.sort_values("rank").reset_index(drop=True)
            scores["scored_at"] = datetime.now(timezone.utc).replace(tzinfo=None)

            # 4) write back to the database (replace, so reruns don't stack old rankings)
            con.execute("CREATE OR REPLACE TABLE health_scores AS SELECT * FROM scores")

        show = ["rank", "repo", "health_score"] + [f"{d}_score" for d in WEIGHTS]
        logger.info("[RANKING] Health scores (z-score units, higher = healthier):")
        for line in scores[show].round(3).to_string(index=False).splitlines():
            logger.info("    " + line)
        logger.info("Wrote table health_scores to packages.duckdb")
        return scores
    finally:
        stop_file_log(log_handler)

# Task 6: plots

PLOTS_DIR = Path("plots")
REPO_COLORS = dict(zip(REPOS, ["#1f77b4", "#ff7f0e", "#2ca02c"]))  # one fixed color per repo, used in EVERY plot
DIMENSIONS = list(WEIGHTS)                  # same dimensions and order as Task 5


def save_plot(fig, name):
    """Save a figure to plots/, close it (frees memory), return the path."""
    path = PLOTS_DIR / name
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return path


def plot_dimension_profile(con):
    """Plot 1: small-multiples bar chart, one panel per repo, ordered by final rank."""
    scores = con.execute("SELECT * FROM health_scores ORDER BY rank").df()
    labels = [f"{d.replace('_', ' ')} ({WEIGHTS[d]:.0%})" for d in DIMENSIONS]  # show the weight next to each dimension

    fig, axes = plt.subplots(1, len(scores), figsize=(16, 5), sharex=True, sharey=True)
    for ax, (_, row) in zip(axes, scores.iterrows()):
        values = [row[f"{d}_score"] for d in DIMENSIONS]
        ax.barh(labels, values, color=REPO_COLORS[row["repo"]])
        ax.axvline(0, color="gray", linewidth=0.8)          # 0 = average of the 3 repos
        ax.set_title(f"#{int(row['rank'])}  {row['repo']}\nhealth score = {row['health_score']:.2f}")
        ax.set_xlabel("Subscore (z-score: std. devs from 3-repo mean)")
        ax.grid(axis="x", alpha=0.3)
    axes[0].invert_yaxis()                                  # first dimension on top (shared axis, so only once)
    fig.suptitle("Health dimension profile, ordered healthiest → least healthy", fontsize=14)
    fig.tight_layout()
    return save_plot(fig, "dimension_profile.png")


TREND_PANELS = [   # (column in mart_repo_monthly, panel title, y-axis label with units)
    ("commits",                   "Commits",                     "commits / month"),
    ("prs_opened",                "PRs opened",                  "PRs / month"),
    ("prs_merged",                "PRs merged",                  "PRs / month"),
    ("merge_ratio",               "Merge ratio",                 "merged ÷ (merged + closed unmerged)"),
    ("median_first_review_hours", "Median time to first review", "hours (log scale)"),
    ("active_contributors",       "Active PR authors",           "distinct non-bot authors / month"),
]


def plot_monthly_trends(con):
    """Plot 2: monthly small multiples, one panel per metric, one line per repo."""
    monthly = con.execute("SELECT * FROM mart_repo_monthly ORDER BY repo, month").df()
    monthly["month"] = pd.to_datetime(monthly["month"])

    fig, axes = plt.subplots(3, 2, figsize=(14, 12), sharex=True)
    for ax, (col, title, unit) in zip(axes.flat, TREND_PANELS):
        for repo, g in monthly.groupby("repo"):
            full = g[~g["is_partial_month"]]
            tail = g.iloc[-2:]              # last complete month + partial month (data is sorted by month)
            ax.plot(full["month"], full[col], color=REPO_COLORS[repo], label=repo, linewidth=1.6)
            ax.plot(tail["month"], tail[col], color=REPO_COLORS[repo], linewidth=1.2, linestyle="--", alpha=0.4)
        if col == "median_first_review_hours":
            ax.set_yscale("log")            # review times are very right-skewed; log keeps spikes from flattening everything
        ax.set_title(title)
        ax.set_ylabel(unit)
        ax.grid(alpha=0.3)

    partial = monthly.loc[monthly["is_partial_month"], "month"]
    if not partial.empty:                   # mark the current, incomplete month so a "drop" isn't misread
        for ax in axes.flat:
            ax.axvline(partial.min(), color="gray", linestyle=":", linewidth=1)

    for ax in axes[-1]:
        ax.set_xlabel("Month")
    handles, names = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, names, loc="upper center", ncol=3, bbox_to_anchor=(0.5, 0.96))
    fig.suptitle("Monthly trends, Jan 2024 to run month (faded dashed = partial current month)", fontsize=14)
    fig.autofmt_xdate()
    fig.tight_layout(rect=[0, 0, 1, 0.93])
    return save_plot(fig, "monthly_trends.png")


def bubble_size(n_authors):
    """Bubble area grows with the number of active authors."""
    return 20 + 6 * n_authors


def plot_relationship(con):
    """Plot 3: bubble chart, 4 variables: x = review speed, y = merge ratio, size = contributors, color = repo."""
    df = con.execute("""
        SELECT repo, month, median_first_review_hours, merge_ratio, active_contributors
        FROM mart_repo_monthly
        WHERE NOT is_partial_month
          AND median_first_review_hours IS NOT NULL
          AND merge_ratio IS NOT NULL
    """).df()

    fig, ax = plt.subplots(figsize=(11, 7))
    for repo, g in df.groupby("repo"):
        ax.scatter(g["median_first_review_hours"], g["merge_ratio"],
                   s=bubble_size(g["active_contributors"]), color=REPO_COLORS[repo],
                   alpha=0.55, edgecolors="white", linewidth=0.5)

    ax.set_xscale("log")
    ax.set_xlabel("Median time to first review (hours, log scale)")
    ax.set_ylabel("Merge ratio (merged ÷ (merged + closed unmerged))")
    ax.set_title("Review speed vs. merge ratio: one bubble per repo-month (complete months)")
    ax.grid(alpha=0.3)

    # two legends: color = repo, size = active authors
    color_handles = [Line2D([0], [0], marker="o", linestyle="", color=c, markersize=9, label=r)
                     for r, c in REPO_COLORS.items()]
    size_handles = [ax.scatter([], [], s=bubble_size(n), color="gray", alpha=0.5, label=f"{n} authors")
                    for n in (10, 30, 60)]
    repo_legend = ax.legend(handles=color_handles, title="Repo", loc="upper left", bbox_to_anchor=(1.02, 1))
    ax.add_artist(repo_legend)              # keep the first legend when adding the second
    ax.legend(handles=size_handles, title="Active PR authors / month", loc="upper left",
              bbox_to_anchor=(1.02, 0.6), labelspacing=1.5)
    return save_plot(fig, "relationship.png")


@task
def plot():
    logger = get_run_logger()
    log_handler = start_file_log("plot")
    try:
        PLOTS_DIR.mkdir(exist_ok=True)
        with duckdb.connect(DB_PATH, read_only=True) as con:     # plots only read
            paths = [
                plot_dimension_profile(con),
                plot_monthly_trends(con),
                plot_relationship(con),
            ]
        for p in paths:
            logger.info(f"Saved {p}")
        return paths
    finally:
        stop_file_log(log_handler)

@flow(name="fpc8rb-package-health-flow")   # the main flow, named with my computing ID
def main():
    logger = get_run_logger()
    extract()
    load()
    transform()
    validate()
    model()
    plot()
    logger.info(f"Flow finished | API odometer: {REST_LIMITER.total() + GRAPHQL_LIMITER.total()} requests this run")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "deploy":
        # EXTENDED: register the deployment on the SDS server (midnight Eastern on the 28th of every month)
        main.from_source(
            source=GitRepository(
                url=GIT_URL,
                branch="main",
                credentials={"access_token": Secret.load(SECRET_BLOCK)},  # the block itself, NOT .get()
            ),
            entrypoint="main.py:main",
        ).deploy(
            name="fpc8rb-deployment",
            work_pool_name=WORK_POOL,
            schedule=Cron("0 0 28 * *", timezone="America/New_York"),
            job_variables={
                "cpu_request": "2",
                "cpu_limit": "2",
                "memory_request": "2Gi",
                "memory_limit": "4Gi",
            },
        )
    else:
        main()                              # normal run: python main.py