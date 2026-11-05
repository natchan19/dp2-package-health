# Prefect Deployments

All previous in-class examples of Prefect flows have run (executed) on student laptops, while their logging and output has been visible through the SDS Prefect server https://sds-prefect.pods.uvarc.io/.

However, an advanced feature of Prefect is that it can run scheduled or "detached" flows on the server itself. 

Here's how to set that up and enable it:

## Blocks / Secrets

1. Keep your entire flow script and all related files in a single repository. You will need the repo URL as part of the deployment.
2. Any private ENV variables your script depends on (such as your `GH_PAT`) must first be published to the Prefect Server as "Blocks" (i.e. a feature that can store secret variables you can call within your code).
   1. Go to https://sds-prefect.pods.uvarc.io/v2/blocks
   2. Select "+ New storage block"
   3. Select "Secret" (a generic secret), then "Create"
   4. Give the block a unique **name**, using your computing ID, such as `nem2p-pat` (lowercase letters, numbers, and dashes only). The value should be of the "password" type and contain the actual value of your PAT.
   5. Click "Save".
3. To use a Prefect Block within your flow, use this syntax:

    ```
    from prefect.blocks.system import Secret

    my_secret = Secret.load("nem2p-pat")

    # Access the stored secret in a reusable object
    secret = my_secret.get()
    ```

## Deployments

See the [reference example](https://gist.github.com/nmagee/177f916afefbc7ae5bcfa7e213ca5dd9) for all details and setup, but the crux is found in the `__main__` handler at the bottom:

```
if __name__ == "__main__":
    # runs midnight Eastern on the 28th of every month
    <flow_function_name>.from_source(
        source=GIT_URL,
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        name="package-health",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
        },
    )
```

In the reference example a GitHub Gist repository was used, but any normal GitHub repo will work, using the `https://` prefix with the `.git` suffix.

### Private repositories

If your repo is private, the Prefect worker needs your PAT to clone it. A PAT with no scopes can only read public repositories, so generate a new one that can also read private repositories, and store it in your Secret block in place of the old one:

1. Go to GitHub → Settings → Developer settings → Personal access tokens → **Tokens (classic)** → "Generate new token (classic)".
2. Set an expiration that lasts past the end of the semester (60 days).
3. Check the **`repo`** scope. No other scopes are needed.
4. Copy the token and update the value of your Secret block (e.g. `nem2p-pat`).

A fine-grained token also works if you prefer narrower access: grant it access to your project repository with **Contents: Read-only** permission.

Instead of passing `GIT_URL` as a plain string, wrap it in a `GitRepository` object and pass your Secret block as the credential:

```
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository

# be sure to use your PAT block below
if __name__ == "__main__":
    <flow_function_name>.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            credentials={"access_token": Secret.load("nem2p-pat")},
        ),
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        ...  # same deploy() arguments as above
    )
```

Pass the loaded `Secret` block itself, not `Secret.load(...).get()`. The deployment then stores only a reference to the block, and the worker fetches the token at run time, so the PAT is never written into the deployment's configuration.

The entrypoint should be the filename+primary flow function name, like this:

    main.py:package_health_flow

Keep the following values as written above:

- `WORK_POOL = "uvasds-k8s-pool"`
- `job_variables` and its values

To publish your deployment once written (and the entire code including your GIT_URL is correct and its content up-to-date), run this command from your project, pointing at the flow's entrypoint:

    prefect deploy ./main.py:<flow_function_name> \
        --name nem2p-deployment \
        --pool uvasds-k8s-pool

## Test your deployment

You should see your deployment listed in https://sds-prefect.pods.uvarc.io/v2/deployments

Select it to see details and any previous runs. Use the blue "Run" button in the upper-right to trigger a run, which you can then follow like any other run.

**For this project, trigger your deployment manually once.** The first scheduled run may not fall before the due date, so a manual run from the "Run" button is what you submit. Copy its log into `DEPLOYMENTS.md` along with your deployment command.

See the [NYC-Taxi-Monthly](https://sds-prefect.pods.uvarc.io/v2/deployments/deployment/987975de-1d75-48d3-810e-251d9e077b16?tab=Runs) sample deployment and try running it for yourself.

The savvy BSDS student will recognize that some outputs such as plots will not be available since they are built into the remote environment executing the code. This is okay ;^)

(In production the plots would be copied off to remote storage like S3, etc.)

---

# My Deployment (fpc8rb)

Deployed to the SDS Prefect server (`uvasds-k8s-pool`) on a monthly schedule: midnight America/New_York on the 28th (`Cron("0 0 28 * *")`). The GitHub token comes from the Prefect Secret block `fpc8rb-pat`, which is also used to clone this private repo.

Each run starts in a fresh pod with no `data/` or `packages.duckdb`, so a server run is a full run. Run locally, the same flow is incremental (`_LOADED` + `_load_state` watermark). Plots are created inside the pod and aren't kept.

## Deployment command

```bash
PREFECT_API_URL=https://sds-prefect.pods.uvarc.io/api PREFECT_API_AUTH_STRING='<username:password>' python main.py deploy
```

Output:

```
Successfully created/updated all deployments!
fpc8rb-package-health-flow/fpc8rb-deployment | applied
```

## Manually triggered run

Triggered with the "Run" button on https://sds-prefect.pods.uvarc.io/v2/deployments

```
Flow run `loyal-kestrel` (flow run ID `188d25da-6188-43d0-bd90-94ce8b0b217a`), triggered manually from the Prefect UI, finished in state **Completed** in about 3.5 minutes (00:04:38 → 00:08:05 UTC). The full log is in the Prefect UI under this run; key lines are below (repeated per-page and "Finished in state Completed()" lines removed).

```
2026-11-05 00:04:38 | Worker 'KubernetesWorker 59b8229a-...' submitting flow run '188d25da-6188-43d0-bd90-94ce8b0b217a'
2026-11-05 00:04:38 | Kubernetes job 'loyal-kestrel-lpgvf' created in namespace 'uvasds-services'
2026-11-05 00:04:42 | Executing deployment step: git_clone
2026-11-05 00:04:43 | Deployment step 'git_clone' completed successfully
2026-11-05 00:04:46 | Beginning flow run 'loyal-kestrel' for flow 'fpc8rb-package-health-flow'

# Task 1: Extract (3 repos in parallel)
2026-11-05 00:04:46 | No data/raw yet: first run, fetching the full window.
2026-11-05 00:04:47 | dask/dask commits page 1: 100 records | Rate limit remaining: 4999
2026-11-05 00:04:47 | scikit-learn/scikit-learn commits page 1: 100 records | Rate limit remaining: 4998
2026-11-05 00:04:47 | plotly/plotly.py commits page 1: 100 records | Rate limit remaining: 4997
...
2026-11-05 00:04:52 | dask/dask commits: 1371 records | 14 pages fetched, 0 skipped (already on disk)
2026-11-05 00:04:58 | plotly/plotly.py commits: 2831 records | 29 pages fetched, 0 skipped (already on disk)
2026-11-05 00:05:01 | scikit-learn/scikit-learn commits: 3364 records | 34 pages fetched, 0 skipped (already on disk)
2026-11-05 00:05:19 | plotly/plotly.py graphql_pulls: 900 PRs, 1822 reviews | 9 pages fetched, 0 skipped (already on disk)
2026-11-05 00:05:27 | dask/dask graphql_pulls: 1500 PRs, 2857 reviews | 15 pages fetched, 0 skipped (already on disk)
2026-11-05 00:07:44 | scikit-learn/scikit-learn graphql_pulls: 6400 PRs, 25828 reviews | 64 pages fetched, 0 skipped (already on disk)
2026-11-05 00:07:44 | [TIMING] extract total: 178s (mode: GraphQL)
2026-11-05 00:07:44 | API odometer by endpoint: {'commits': 77, 'releases': 4, 'graphql_pulls': 88}
2026-11-05 00:07:44 | API odometer: 169 requests this run

# Task 2: Load
2026-11-05 00:07:45 | raw_commits: 7566 records in files | rows before: 0 | rows after: 7566
2026-11-05 00:07:45 | raw_pull_requests: 8800 records in files | rows before: 0 | rows after: 8800
2026-11-05 00:07:45 | raw_pr_reviews: 30507 records in files | rows before: 0 | rows after: 30507
2026-11-05 00:07:45 | raw_releases: 204 records in files | rows before: 0 | rows after: 204
2026-11-05 00:07:45 | Load-state entries: 12 (expected: 12)
2026-11-05 00:07:47 | DuckDB transaction committed
2026-11-05 00:07:48 | Created data/raw/_LOADED

# Task 3: dbt build
2026-11-05 00:07:58 | Found 8 models, 29 data tests, 4 sources, 500 macros
2026-11-05 00:07:58 | Done. PASS=37 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=37
2026-11-05 00:07:58 | dbt build passed: all models built and all tests passed

# Task 4: Validation
2026-11-05 00:08:00 | [C] dask/dask: 0 commits in 2026-10-01, verified on GitHub, allowed
2026-11-05 00:08:01 | All completeness checks passed

# Task 5: Model
2026-11-05 00:08:01 | [RANKING] Health scores (z-score units, higher = healthier):
     rank                      repo  health_score  responsiveness_score  throughput_score  activity_score  backlog_score  release_cadence_score
        1                 dask/dask         0.320                 0.127             1.062          -1.154          0.254                  1.011
        2          plotly/plotly.py        -0.136                -0.890            -0.342           0.617          0.848                 -0.023
        3 scikit-learn/scikit-learn        -0.184                 0.764            -0.720           0.537         -1.103                 -0.988
2026-11-05 00:08:01 | Wrote table health_scores to packages.duckdb

# Task 6: Plot
2026-11-05 00:08:04 | Saved plots/dimension_profile.png
2026-11-05 00:08:04 | Saved plots/monthly_trends.png
2026-11-05 00:08:04 | Saved plots/relationship.png

2026-11-05 00:08:04 | Flow finished | API odometer: 169 requests this run
2026-11-05 00:08:05 | Finished in state Completed()
```
```