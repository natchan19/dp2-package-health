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

# Full run here

timestamp,level,flow_run_id,task_run_id,message
2026-11-05 00:04:38.049551+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Worker 'KubernetesWorker 59b8229a-1097-400e-afd7-b4547b8611e4' submitting flow run '188d25da-6188-43d0-bd90-94ce8b0b217a'
2026-11-05 00:04:38.243032+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Creating Kubernetes job...
2026-11-05 00:04:38.257504+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Kubernetes job 'loyal-kestrel-lpgvf' created in namespace 'uvasds-services'
2026-11-05 00:04:38.267134+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Flow run 'loyal-kestrel' submitted to infrastructure
2026-11-05 00:04:42.731084+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Running 1 deployment pull step(s)
2026-11-05 00:04:42.738479+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Executing deployment step: git_clone
2026-11-05 00:04:43.411030+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Deployment step 'git_clone' completed successfully
2026-11-05 00:04:43.460842+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,All deployment steps completed successfully
2026-11-05 00:04:46.619974+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Beginning flow run 'loyal-kestrel' for flow 'fpc8rb-package-health-flow'
2026-11-05 00:04:46.656009+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,"No data/raw yet: first run, fetching the full window."
2026-11-05 00:04:47.116281+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c9-7a81-b05e-4634839c7ff9,Finished in state Completed()
2026-11-05 00:04:47.117434+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 1: 100 records | Rate limit remaining: 4999
2026-11-05 00:04:47.189820+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7cb-707c-8950-11bec1537bd6,Finished in state Completed()
2026-11-05 00:04:47.190747+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 1: 100 records | Rate limit remaining: 4998
2026-11-05 00:04:47.248912+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7ca-71b8-8a70-2319687507a0,Finished in state Completed()
2026-11-05 00:04:47.249848+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 1: 100 records | Rate limit remaining: 4997
2026-11-05 00:04:47.615381+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b99c-7589-bc26-2beab8b861d5,Finished in state Completed()
2026-11-05 00:04:47.616471+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 2: 100 records | Rate limit remaining: 4996
2026-11-05 00:04:47.656460+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b9e5-74f2-9d0a-da32c9fcffc0,Finished in state Completed()
2026-11-05 00:04:47.657434+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 2: 100 records | Rate limit remaining: 4995
2026-11-05 00:04:47.679206+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ba20-719c-b3ea-ccc8a1249e42,Finished in state Completed()
2026-11-05 00:04:47.680076+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 2: 100 records | Rate limit remaining: 4994
2026-11-05 00:04:48.066634+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bbd2-79bd-86ab-28827f94670e,Finished in state Completed()
2026-11-05 00:04:48.067610+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 3: 100 records | Rate limit remaining: 4991
2026-11-05 00:04:48.107861+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bbbf-7a49-8f46-01fb67f985eb,Finished in state Completed()
2026-11-05 00:04:48.108656+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 3: 100 records | Rate limit remaining: 4992
2026-11-05 00:04:48.191212+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bb91-738d-b85b-ffdcdd981439,Finished in state Completed()
2026-11-05 00:04:48.192165+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 3: 100 records | Rate limit remaining: 4993
2026-11-05 00:04:48.516114+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bd7c-70d6-accf-1eb414d958df,Finished in state Completed()
2026-11-05 00:04:48.517202+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 4: 100 records | Rate limit remaining: 4989
2026-11-05 00:04:48.540800+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bd53-7a00-93f1-6515851090a1,Finished in state Completed()
2026-11-05 00:04:48.542763+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 4: 100 records | Rate limit remaining: 4990
2026-11-05 00:04:48.613190+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bdcf-7a0e-8213-b97158e3e40b,Finished in state Completed()
2026-11-05 00:04:48.614864+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 4: 100 records | Rate limit remaining: 4988
2026-11-05 00:04:48.943995+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bf2f-7afc-a678-bd403ba64968,Finished in state Completed()
2026-11-05 00:04:48.944960+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 5: 100 records | Rate limit remaining: 4986
2026-11-05 00:04:48.987290+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bf1a-7723-89cd-b291bc088272,Finished in state Completed()
2026-11-05 00:04:48.988174+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 5: 100 records | Rate limit remaining: 4987
2026-11-05 00:04:49.080479+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-bf75-7e48-a41c-59a6b967ba4a,Finished in state Completed()
2026-11-05 00:04:49.081458+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 5: 100 records | Rate limit remaining: 4985
2026-11-05 00:04:49.429532+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c0c0-73d5-955a-6ccefa38707b,Finished in state Completed()
2026-11-05 00:04:49.431291+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 6: 100 records | Rate limit remaining: 4984
2026-11-05 00:04:49.457669+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c0eb-787d-8890-e8f71ae1e366,Finished in state Completed()
2026-11-05 00:04:49.458857+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 6: 100 records | Rate limit remaining: 4983
2026-11-05 00:04:49.566077+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c148-71c6-ba69-bd6f4daac7f0,Finished in state Completed()
2026-11-05 00:04:49.566999+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 6: 100 records | Rate limit remaining: 4982
2026-11-05 00:04:49.791644+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c2a7-774e-a1bd-474ce9492a7d,Finished in state Completed()
2026-11-05 00:04:49.792613+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 7: 100 records | Rate limit remaining: 4981
2026-11-05 00:04:49.847214+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c2c2-7c5e-92ed-82efc5cfa76a,Finished in state Completed()
2026-11-05 00:04:49.848223+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 7: 100 records | Rate limit remaining: 4980
2026-11-05 00:04:50.069402+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c32e-75be-a199-b4c7a2877d1d,Finished in state Completed()
2026-11-05 00:04:50.070322+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 7: 100 records | Rate limit remaining: 4979
2026-11-05 00:04:50.256088+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c40f-724a-94bf-777edced56d0,Finished in state Completed()
2026-11-05 00:04:50.257156+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 8: 100 records | Rate limit remaining: 4978
2026-11-05 00:04:50.284727+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c448-77bb-9e73-45010d6d8b40,Finished in state Completed()
2026-11-05 00:04:50.285609+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 8: 100 records | Rate limit remaining: 4977
2026-11-05 00:04:50.475716+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c525-7a30-b1c0-12e9273794ee,Finished in state Completed()
2026-11-05 00:04:50.476789+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 8: 100 records | Rate limit remaining: 4976
2026-11-05 00:04:50.680100+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c5e2-7bc3-809a-e27f9e177591,Finished in state Completed()
2026-11-05 00:04:50.681070+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 9: 100 records | Rate limit remaining: 4975
2026-11-05 00:04:50.778530+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c5fd-70a6-aa18-6b4f5ba29990,Finished in state Completed()
2026-11-05 00:04:50.779356+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 9: 100 records | Rate limit remaining: 4974
2026-11-05 00:04:50.897486+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c6bc-7f57-9f6b-79f50da83559,Finished in state Completed()
2026-11-05 00:04:50.898461+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 9: 100 records | Rate limit remaining: 4973
2026-11-05 00:04:51.117240+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c787-7481-837c-473e7d7aa42c,Finished in state Completed()
2026-11-05 00:04:51.118259+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 10: 100 records | Rate limit remaining: 4972
2026-11-05 00:04:51.216635+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c7ea-78c8-b471-9534f4f2c763,Finished in state Completed()
2026-11-05 00:04:51.217584+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 10: 100 records | Rate limit remaining: 4971
2026-11-05 00:04:51.290705+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c861-7373-a37a-ba90d5d396e3,Finished in state Completed()
2026-11-05 00:04:51.291609+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 10: 100 records | Rate limit remaining: 4970
2026-11-05 00:04:51.491442+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c93d-7492-8f9f-2c533e14814a,Finished in state Completed()
2026-11-05 00:04:51.492445+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 11: 100 records | Rate limit remaining: 4969
2026-11-05 00:04:51.672627+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c9a0-7c6f-823c-98dc2d6ec2e3,Finished in state Completed()
2026-11-05 00:04:51.674258+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 11: 100 records | Rate limit remaining: 4968
2026-11-05 00:04:51.703150+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-c9eb-72cc-a14e-e083d970c5b8,Finished in state Completed()
2026-11-05 00:04:51.704240+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 11: 100 records | Rate limit remaining: 4967
2026-11-05 00:04:51.911443+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cab3-7f8a-8008-9be96a59d5d6,Finished in state Completed()
2026-11-05 00:04:51.912602+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 12: 100 records | Rate limit remaining: 4966
2026-11-05 00:04:52.107011+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cb6c-72dc-8b96-cc4bf37e845d,Finished in state Completed()
2026-11-05 00:04:52.107928+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 12: 100 records | Rate limit remaining: 4965
2026-11-05 00:04:52.167318+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cb88-755b-8447-e0bb331675d3,Finished in state Completed()
2026-11-05 00:04:52.168266+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 12: 100 records | Rate limit remaining: 4964
2026-11-05 00:04:52.281932+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cc57-7d06-ae71-bd1c33a04ca6,Finished in state Completed()
2026-11-05 00:04:52.282844+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 13: 100 records | Rate limit remaining: 4963
2026-11-05 00:04:52.531216+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cd1b-7a8d-aba3-0b29641da264,Finished in state Completed()
2026-11-05 00:04:52.532317+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 13: 100 records | Rate limit remaining: 4962
2026-11-05 00:04:52.570872+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cd58-7844-95a7-b443db769761,Finished in state Completed()
2026-11-05 00:04:52.571784+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 13: 100 records | Rate limit remaining: 4961
2026-11-05 00:04:52.687820+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cdc9-78c1-b46f-d2d8ead19830,Finished in state Completed()
2026-11-05 00:04:52.688862+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 14: 100 records | Rate limit remaining: 4960
2026-11-05 00:04:52.940361+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ceeb-71c9-8188-42401fba4821,Finished in state Completed()
2026-11-05 00:04:52.941243+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask commits page 14: 71 records | Rate limit remaining: 4958
2026-11-05 00:04:52.953946+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,"dask/dask commits: 1371 records | 14 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:04:52.965369+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cec4-7fd4-8810-ac8403ebf054,Finished in state Completed()
2026-11-05 00:04:52.966504+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 14: 100 records | Rate limit remaining: 4959
2026-11-05 00:04:53.136428+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-cf60-70c6-b14c-0d8ce5ea37e8,Finished in state Completed()
2026-11-05 00:04:53.137410+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 15: 100 records | Rate limit remaining: 4957
2026-11-05 00:04:53.305881+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d05b-7c3f-b2b0-5ace9584b9e1,Finished in state Completed()
2026-11-05 00:04:53.306938+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,dask/dask releases page 1: 44 records | Rate limit remaining: 4956
2026-11-05 00:04:53.312819+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,"dask/dask releases: 44 records | 1 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:04:53.415908+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d076-7c96-99df-b049f112e428,Finished in state Completed()
2026-11-05 00:04:53.417017+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 15: 100 records | Rate limit remaining: 4955
2026-11-05 00:04:53.585108+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d163-7bda-9c37-a1d94efb7fad,Finished in state Completed()
2026-11-05 00:04:53.586194+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 16: 100 records | Rate limit remaining: 4954
2026-11-05 00:04:53.844614+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d238-7d16-8da4-922aae2194aa,Finished in state Completed()
2026-11-05 00:04:53.845732+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 16: 100 records | Rate limit remaining: 4953
2026-11-05 00:04:53.951080+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d2e1-79c7-a5ef-43c422e2e544,Finished in state Completed()
2026-11-05 00:04:53.952173+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 17: 100 records | Rate limit remaining: 4952
2026-11-05 00:04:54.284062+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d3e5-77e6-b285-be3068ba1bd1,Finished in state Completed()
2026-11-05 00:04:54.285017+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 17: 100 records | Rate limit remaining: 4951
2026-11-05 00:04:54.326802+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d44f-7c52-904a-1b9032bbbcaf,Finished in state Completed()
2026-11-05 00:04:54.327698+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 18: 100 records | Rate limit remaining: 4950
2026-11-05 00:04:54.410461+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d1c2-7f52-8661-0405350766b2,Finished in state Completed()
2026-11-05 00:04:54.714585+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d5c7-7fd8-b4e5-ac3c8497594a,Finished in state Completed()
2026-11-05 00:04:54.715639+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 19: 100 records | Rate limit remaining: 4948
2026-11-05 00:04:54.744648+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d59c-7066-909f-434022d9cde3,Finished in state Completed()
2026-11-05 00:04:54.745840+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 18: 100 records | Rate limit remaining: 4949
2026-11-05 00:04:55.114795+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d74e-72e7-9136-e72e5fb99eb2,Finished in state Completed()
2026-11-05 00:04:55.115787+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 20: 100 records | Rate limit remaining: 4947
2026-11-05 00:04:55.189330+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d769-7d07-8aaa-7d15861d67dc,Finished in state Completed()
2026-11-05 00:04:55.190239+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 19: 100 records | Rate limit remaining: 4946
2026-11-05 00:04:55.542659+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d8da-7550-b877-af25fcde3314,Finished in state Completed()
2026-11-05 00:04:55.543756+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 21: 100 records | Rate limit remaining: 4945
2026-11-05 00:04:55.615648+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d926-704d-b6c0-1459769eca02,Finished in state Completed()
2026-11-05 00:04:55.616583+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 20: 100 records | Rate limit remaining: 4944
2026-11-05 00:04:55.863976+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-d610-7223-9af8-d16e6c64b154,Finished in state Completed()
2026-11-05 00:04:55.910793+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-da87-7f11-b5ef-39342bcd892e,Finished in state Completed()
2026-11-05 00:04:55.911737+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 22: 100 records | Rate limit remaining: 4943
2026-11-05 00:04:56.064314+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-dacf-7975-a237-ea2d4afd8921,Finished in state Completed()
2026-11-05 00:04:56.065316+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 21: 100 records | Rate limit remaining: 4942
2026-11-05 00:04:56.379914+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-dbf7-7aa5-9dd8-c0c20df27919,Finished in state Completed()
2026-11-05 00:04:56.380930+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 23: 100 records | Rate limit remaining: 4941
2026-11-05 00:04:56.497442+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-dc90-7b86-861d-f16a6369546e,Finished in state Completed()
2026-11-05 00:04:56.498369+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 22: 100 records | Rate limit remaining: 4940
2026-11-05 00:04:56.751486+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ddcb-7cbb-aabc-1e64c1ea7f85,Finished in state Completed()
2026-11-05 00:04:56.752542+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 24: 100 records | Rate limit remaining: 4939
2026-11-05 00:04:57.014719+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-de41-72be-9ebe-13f0d70f4041,Finished in state Completed()
2026-11-05 00:04:57.015656+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 23: 100 records | Rate limit remaining: 4938
2026-11-05 00:04:57.182751+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-dbbe-72f0-a0ac-fe45d5e15e13,Finished in state Completed()
2026-11-05 00:04:57.201981+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-df40-762f-8bc6-5eda3cf0b545,Finished in state Completed()
2026-11-05 00:04:57.202794+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 25: 100 records | Rate limit remaining: 4937
2026-11-05 00:04:57.474890+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e046-78a6-beb9-278134c7cb12,Finished in state Completed()
2026-11-05 00:04:57.475983+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 24: 100 records | Rate limit remaining: 4936
2026-11-05 00:04:57.618967+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e101-7303-b014-b2b83a5c17f9,Finished in state Completed()
2026-11-05 00:04:57.619985+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 26: 100 records | Rate limit remaining: 4935
2026-11-05 00:04:57.872579+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e213-778c-ad6b-9364aff6c6a0,Finished in state Completed()
2026-11-05 00:04:57.873519+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 25: 100 records | Rate limit remaining: 4934
2026-11-05 00:04:58.020531+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e2a3-7521-bf26-2c6eadaf4044,Finished in state Completed()
2026-11-05 00:04:58.021441+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 27: 100 records | Rate limit remaining: 4933
2026-11-05 00:04:58.279690+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e3a0-7358-b1dd-7da213bcd1ff,Finished in state Completed()
2026-11-05 00:04:58.280673+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 26: 100 records | Rate limit remaining: 4932
2026-11-05 00:04:58.396101+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e434-7fcc-a95f-79b78185c5ed,Finished in state Completed()
2026-11-05 00:04:58.397037+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 28: 100 records | Rate limit remaining: 4931
2026-11-05 00:04:58.636738+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e0e6-7ee8-b70b-432b2c9f3854,Finished in state Completed()
2026-11-05 00:04:58.655401+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e5ac-707e-a7e4-dae35ed8fcae,Finished in state Completed()
2026-11-05 00:04:58.657194+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py commits page 29: 31 records | Rate limit remaining: 4929
2026-11-05 00:04:58.663910+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,"plotly/plotly.py commits: 2831 records | 29 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:04:58.706841+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e537-722e-97b7-f542617ba609,Finished in state Completed()
2026-11-05 00:04:58.707856+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 27: 100 records | Rate limit remaining: 4930
2026-11-05 00:04:59.173266+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e6e6-7647-89cc-8f944e198268,Finished in state Completed()
2026-11-05 00:04:59.175349+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 28: 100 records | Rate limit remaining: 4927
2026-11-05 00:04:59.203068+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e6aa-7579-b462-408a510b84dd,Finished in state Completed()
2026-11-05 00:04:59.204958+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py releases page 1: 100 records | Rate limit remaining: 4928
2026-11-05 00:04:59.529501+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e8d3-7b06-a54a-0ffad807a480,Finished in state Completed()
2026-11-05 00:04:59.530444+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py releases page 2: 9 records | Rate limit remaining: 4925
2026-11-05 00:04:59.532859+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,"plotly/plotly.py releases: 109 records | 2 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:04:59.607817+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e8b8-70a6-887d-e381e379b641,Finished in state Completed()
2026-11-05 00:04:59.608789+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 29: 100 records | Rate limit remaining: 4926
2026-11-05 00:05:00.014289+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ea68-71a3-854e-fa0f3bdfef7a,Finished in state Completed()
2026-11-05 00:05:00.015493+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 30: 100 records | Rate limit remaining: 4924
2026-11-05 00:05:00.443322+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ebff-7c4b-abb5-69df3c90c0f4,Finished in state Completed()
2026-11-05 00:05:00.444459+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 31: 100 records | Rate limit remaining: 4923
2026-11-05 00:05:00.755813+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-e696-7e4a-83d6-069b8a1472b8,Finished in state Completed()
2026-11-05 00:05:00.860168+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-edac-79a5-96dd-cfe4ea67513b,Finished in state Completed()
2026-11-05 00:05:00.862460+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 32: 100 records | Rate limit remaining: 4922
2026-11-05 00:05:00.871985+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ea0e-7dbe-96de-e28e285147e3,Finished in state Completed()
2026-11-05 00:05:01.316509+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ef5c-7978-b310-dab5375a36bd,Finished in state Completed()
2026-11-05 00:05:01.317816+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 33: 100 records | Rate limit remaining: 4921
2026-11-05 00:05:01.686214+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-f116-70a8-91cb-a075cb1ee99e,Finished in state Completed()
2026-11-05 00:05:01.687648+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn commits page 34: 64 records | Rate limit remaining: 4920
2026-11-05 00:05:01.698390+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,"scikit-learn/scikit-learn commits: 3364 records | 34 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:05:02.025131+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-f283-71ff-94e4-16092df3522e,Finished in state Completed()
2026-11-05 00:05:02.026220+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn releases page 1: 51 records | Rate limit remaining: 4919
2026-11-05 00:05:02.032379+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,"scikit-learn/scikit-learn releases: 51 records | 1 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:05:02.771501+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-eede-75da-9c86-8aa7bc13dd22,Finished in state Completed()
2026-11-05 00:05:03.085371+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-ef52-7f8f-bf17-de0a0af6332b,Finished in state Completed()
2026-11-05 00:05:03.896064+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-f3d1-7a30-989f-b2c018e3f147,Finished in state Completed()
2026-11-05 00:05:04.705820+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-f6bc-7366-b105-c12f7cd26a54,Finished in state Completed()
2026-11-05 00:05:04.722132+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-f7f5-79df-bd5d-97b56d8e36c8,Finished in state Completed()
2026-11-05 00:05:06.566758+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-fb26-754b-a3fe-0372c0e643d5,Finished in state Completed()
2026-11-05 00:05:06.683142+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-fe4c-7426-b960-040609332ccc,Finished in state Completed()
2026-11-05 00:05:06.840294+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-fe5a-7edc-9aa1-6fa8b85423f7,Finished in state Completed()
2026-11-05 00:05:08.658721+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-0604-75cb-99e8-bdcb8404a785,Finished in state Completed()
2026-11-05 00:05:08.725190+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-0592-7b3e-817b-02413e0527cb,Finished in state Completed()
2026-11-05 00:05:10.214691+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-06a1-7b27-9c2e-e82b5120b12a,Finished in state Completed()
2026-11-05 00:05:11.599540+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-0e00-7411-9a13-740871e31c94,Finished in state Completed()
2026-11-05 00:05:12.589480+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-13d2-7991-83eb-d02cfc6ea87c,Finished in state Completed()
2026-11-05 00:05:13.859628+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-1941-79f6-a860-4892f0fa9ad2,Finished in state Completed()
2026-11-05 00:05:14.452221+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-1d1a-7080-89ad-8d1b9c919f96,Finished in state Completed()
2026-11-05 00:05:15.691963+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-220f-7ee9-ba3a-dd4d5784a286,Finished in state Completed()
2026-11-05 00:05:16.005856+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-0dbb-7492-8c90-2391e5ee4760,Finished in state Completed()
2026-11-05 00:05:16.264997+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-2460-7d02-ba48-6be089ca969d,Finished in state Completed()
2026-11-05 00:05:17.762467+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-2936-7af7-930f-4815cd4d0f05,Finished in state Completed()
2026-11-05 00:05:18.366446+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-2a70-7b76-8b7c-be29db3834ce,Finished in state Completed()
2026-11-05 00:05:19.017025+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-2b70-7b33-a59c-3d9c0babf0b5,Finished in state Completed()
2026-11-05 00:05:19.025251+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,"plotly/plotly.py graphql_pulls: passed 2024-01-01T00:00:00Z, stopping"
2026-11-05 00:05:19.026088+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,"plotly/plotly.py graphql_pulls: 900 PRs, 1822 reviews | 9 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:05:19.026899+00:00,30,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,plotly/plotly.py: 1 PRs have more than 100 reviews; only their first 100 were fetched
2026-11-05 00:05:19.027682+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,[TIMING] plotly/plotly.py PRs + reviews via GraphQL: 19s
2026-11-05 00:05:19.029713+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c5-7da0-9ac9-49f7ec21266e,Finished in state Completed()
2026-11-05 00:05:20.047778+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-314c-70f6-b617-cd79370ca160,Finished in state Completed()
2026-11-05 00:05:20.686507+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-33a8-74aa-85cb-859051291ea2,Finished in state Completed()
2026-11-05 00:05:22.846776+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-3cb9-77f8-8907-84d032f69517,Finished in state Completed()
2026-11-05 00:05:23.602162+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-3a3c-7021-b14c-2acc8742c338,Finished in state Completed()
2026-11-05 00:05:25.230212+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-4529-7fe8-b739-3f6fee9443c6,Finished in state Completed()
2026-11-05 00:05:27.061775+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-4823-76f7-9bc3-e54193b51e5a,Finished in state Completed()
2026-11-05 00:05:27.084708+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-4e77-7337-b1a0-c8a52b729aaa,Finished in state Completed()
2026-11-05 00:05:27.093688+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,"dask/dask graphql_pulls: passed 2024-01-01T00:00:00Z, stopping"
2026-11-05 00:05:27.094402+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,"dask/dask graphql_pulls: 1500 PRs, 2857 reviews | 15 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:05:27.095295+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,[TIMING] dask/dask PRs + reviews via GraphQL: 34s
2026-11-05 00:05:27.097418+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c3-7424-9f54-06dd22b54d5d,Finished in state Completed()
2026-11-05 00:05:29.387188+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-55a3-7d0d-85cb-3062fa3efa94,Finished in state Completed()
2026-11-05 00:05:32.108062+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-5eb5-7a15-8e95-c8935c88ee2a,Finished in state Completed()
2026-11-05 00:05:34.115528+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-6959-7618-a355-a2a6c90d20db,Finished in state Completed()
2026-11-05 00:05:37.239722+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-712c-70d4-b6f3-f9c614efa800,Finished in state Completed()
2026-11-05 00:05:39.461727+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-7d61-7d71-ab73-e56c3f45cf90,Finished in state Completed()
2026-11-05 00:05:41.702414+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-8611-7fc2-b42c-25bf1286232c,Finished in state Completed()
2026-11-05 00:05:44.631573+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-8ed4-7a69-9f6f-7ddb417e0634,Finished in state Completed()
2026-11-05 00:05:47.886903+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-9a42-787d-b23a-4c92daa562a8,Finished in state Completed()
2026-11-05 00:05:50.593725+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-a6fa-73a7-a094-d164a2f717aa,Finished in state Completed()
2026-11-05 00:05:52.927529+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-b18c-7480-a29c-a91d13cc72dc,Finished in state Completed()
2026-11-05 00:05:55.416974+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-baac-7ef8-978f-4c59640af0dd,Finished in state Completed()
2026-11-05 00:05:57.077769+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-c467-7d43-b4ff-6a4edff4218a,Finished in state Completed()
2026-11-05 00:05:59.898671+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-cade-7076-a4ee-b4008963dbb0,Finished in state Completed()
2026-11-05 00:06:02.284188+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-d5ea-7386-9138-7c0d48c2eeaf,Finished in state Completed()
2026-11-05 00:06:05.713839+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-df39-7ac7-aecb-4de7d6a41b88,Finished in state Completed()
2026-11-05 00:06:08.028367+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-eca0-7cfa-ac45-af11d3eb5767,Finished in state Completed()
2026-11-05 00:06:10.022708+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-f5a8-7db6-b839-9d755c4292af,Finished in state Completed()
2026-11-05 00:06:12.328693+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a906-fd71-73d3-9a75-8995ef899c57,Finished in state Completed()
2026-11-05 00:06:15.432320+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-0675-7a6b-ba97-8bc041c0e1d4,Finished in state Completed()
2026-11-05 00:06:18.165156+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-1298-7a85-9f84-854d5aa8d1f4,Finished in state Completed()
2026-11-05 00:06:20.349499+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-1d40-7b07-9a4f-a5c93142bf5e,Finished in state Completed()
2026-11-05 00:06:22.547978+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-25c6-7bd9-ae2f-2aa7efa8ea3d,Finished in state Completed()
2026-11-05 00:06:25.066040+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-2e5d-769c-a702-d2a5cd788bdb,Finished in state Completed()
2026-11-05 00:06:27.804097+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-3835-7ad6-a786-500de94e713c,Finished in state Completed()
2026-11-05 00:06:30.261301+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-42e8-7078-95c4-509acad58bc8,Finished in state Completed()
2026-11-05 00:06:32.513984+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-4c81-7167-979e-15e12320cabe,Finished in state Completed()
2026-11-05 00:06:34.833338+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-554d-7175-88f6-8c67e11c8c29,Finished in state Completed()
2026-11-05 00:06:37.142137+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-5e5c-7392-8afa-1ad1c1e4307e,Finished in state Completed()
2026-11-05 00:06:39.817294+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-6762-75db-a77e-8e76904efec7,Finished in state Completed()
2026-11-05 00:06:42.448531+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-71d6-7f9e-ba58-12453569f00a,Finished in state Completed()
2026-11-05 00:06:44.920126+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-7c1f-7dc6-88ab-6e5df2249857,Finished in state Completed()
2026-11-05 00:06:47.087009+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-85c4-7b0e-8d8e-ab0f161b5d6b,Finished in state Completed()
2026-11-05 00:06:50.103512+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-8e3c-7399-ba41-d2764d10e911,Finished in state Completed()
2026-11-05 00:06:52.651613+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-9a04-7ef3-87f5-3ccc35b5a02f,Finished in state Completed()
2026-11-05 00:06:55.661995+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-a3f7-77d0-89ff-79eda1c4e3e6,Finished in state Completed()
2026-11-05 00:06:57.694097+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-afba-785c-8dfb-cd25d0c34a2e,Finished in state Completed()
2026-11-05 00:07:00.318166+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-b7a8-7846-9892-dd75280a4d85,Finished in state Completed()
2026-11-05 00:07:03.131194+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-c1ec-78c9-8242-f4fc6830ca6c,Finished in state Completed()
2026-11-05 00:07:05.451394+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-cce8-722c-865f-7b666cdc647a,Finished in state Completed()
2026-11-05 00:07:07.899675+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-d5f5-7874-b191-150fc3977d17,Finished in state Completed()
2026-11-05 00:07:10.246717+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-df88-7a25-8743-cb103a2a0acb,Finished in state Completed()
2026-11-05 00:07:12.614938+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-e8b1-7abd-b005-1065ed873fa8,Finished in state Completed()
2026-11-05 00:07:14.750454+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-f1f4-72c5-91c7-c46fc17460f6,Finished in state Completed()
2026-11-05 00:07:17.365949+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a907-fa4a-71ad-8006-16c3611e99e6,Finished in state Completed()
2026-11-05 00:07:20.463467+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-0483-78f8-9b14-0548b71e85bd,Finished in state Completed()
2026-11-05 00:07:22.496033+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-109f-7cfe-bb11-825459d1a6ad,Finished in state Completed()
2026-11-05 00:07:25.583739+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-188e-7325-bb20-c19a7133238a,Finished in state Completed()
2026-11-05 00:07:27.713003+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-249e-76e2-9eea-914c8e821f51,Finished in state Completed()
2026-11-05 00:07:30.247619+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-2ced-79cf-b564-b4b52be6d4de,Finished in state Completed()
2026-11-05 00:07:33.302753+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-36d4-7403-b082-3cce13ff8abd,Finished in state Completed()
2026-11-05 00:07:36.384539+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-42c2-7d5e-8d6b-2039a30388bc,Finished in state Completed()
2026-11-05 00:07:38.697616+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-4ed1-7d93-a46e-aad7a4ccfec9,Finished in state Completed()
2026-11-05 00:07:41.287543+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-57d4-7570-a224-bc9480ff2bf1,Finished in state Completed()
2026-11-05 00:07:44.303498+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-61f3-7a8e-a6c2-18e58c13b5c8,Finished in state Completed()
2026-11-05 00:07:44.315432+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,"scikit-learn/scikit-learn graphql_pulls: passed 2024-01-01T00:00:00Z, stopping"
2026-11-05 00:07:44.316256+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,"scikit-learn/scikit-learn graphql_pulls: 6400 PRs, 25828 reviews | 64 pages fetched, 0 skipped (already on disk)"
2026-11-05 00:07:44.317122+00:00,30,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,scikit-learn/scikit-learn: 10 PRs have more than 100 reviews; only their first 100 were fetched
2026-11-05 00:07:44.317834+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,[TIMING] scikit-learn/scikit-learn PRs + reviews via GraphQL: 162s
2026-11-05 00:07:44.319908+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7c2-76e7-91c6-02b276381e14,Finished in state Completed()
2026-11-05 00:07:44.324166+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,scikit-learn/scikit-learn records: commits=3364 pulls=6400 reviews=25828 releases=51
2026-11-05 00:07:44.324967+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,dask/dask records: commits=1371 pulls=1500 reviews=2857 releases=44
2026-11-05 00:07:44.325816+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,plotly/plotly.py records: commits=2831 pulls=900 reviews=1822 releases=109
2026-11-05 00:07:44.326546+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,[TIMING] extract total: 178s (mode: GraphQL)
2026-11-05 00:07:44.327358+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,"API odometer by endpoint: {'commits': 77, 'releases': 4, 'graphql_pulls': 88}"
2026-11-05 00:07:44.328046+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,API odometer: 169 requests this run
2026-11-05 00:07:44.330853+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a905-b7bc-7809-b7f7-8f7f2f9abf19,Finished in state Completed()
2026-11-05 00:07:45.088778+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,raw_commits: 7566 records in files | rows before: 0 | rows after: 7566
2026-11-05 00:07:45.312376+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,raw_pull_requests: 8800 records in files | rows before: 0 | rows after: 8800
2026-11-05 00:07:45.784265+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,raw_pr_reviews: 30507 records in files | rows before: 0 | rows after: 30507
2026-11-05 00:07:45.820757+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,raw_releases: 204 records in files | rows before: 0 | rows after: 204
2026-11-05 00:07:45.845016+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('dask/dask', 'commits', datetime.datetime(2026, 9, 29, 10, 11, 2), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.845940+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('dask/dask', 'pulls', datetime.datetime(2026, 11, 4, 19, 41, 20), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.846910+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('dask/dask', 'releases', datetime.datetime(2026, 8, 24, 19, 22, 50), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.847699+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('dask/dask', 'reviews', datetime.datetime(2026, 9, 29, 10, 10, 55), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.848536+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('plotly/plotly.py', 'commits', datetime.datetime(2026, 11, 3, 22, 37, 27), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.849251+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('plotly/plotly.py', 'pulls', datetime.datetime(2026, 11, 4, 21, 38, 39), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.850060+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('plotly/plotly.py', 'releases', datetime.datetime(2026, 9, 15, 19, 15, 12), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.850765+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('plotly/plotly.py', 'reviews', datetime.datetime(2026, 11, 4, 4, 30, 27), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.851604+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('scikit-learn/scikit-learn', 'commits', datetime.datetime(2026, 11, 4, 18, 30, 7), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.852305+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('scikit-learn/scikit-learn', 'pulls', datetime.datetime(2026, 11, 4, 22, 26, 43), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.853107+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('scikit-learn/scikit-learn', 'releases', datetime.datetime(2026, 9, 11, 9, 38, 12), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.853808+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,"_load_state: ('scikit-learn/scikit-learn', 'reviews', datetime.datetime(2026, 11, 4, 20, 33, 30), datetime.datetime(2026, 11, 5, 0, 7, 44, 383458))"
2026-11-05 00:07:45.854638+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,Load-state entries: 12 (expected: 12)
2026-11-05 00:07:47.103691+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,DuckDB transaction committed
2026-11-05 00:07:48.336744+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,Created data/raw/_LOADED
2026-11-05 00:07:48.340271+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-6dcb-7f4d-853d-9adcb4a004fc,Finished in state Completed()
2026-11-05 00:07:58.833082+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:50  Running with dbt=1.12.6
2026-11-05 00:07:58.834913+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:50  Registered adapter: duckdb=1.11.0
2026-11-05 00:07:58.836045+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:51  Unable to do partial parsing because saved manifest not found. Starting full parse.
2026-11-05 00:07:58.836846+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:54  [[33mWARNING[0m]: Configuration paths exist in your dbt_project.yml file which do not apply to any resources.
2026-11-05 00:07:58.837791+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,There are 1 unused configuration paths:
2026-11-05 00:07:58.838610+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,- models.package_health.example
2026-11-05 00:07:58.839354+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,"[0m00:07:54  Found 8 models, 29 data tests, 4 sources, 500 macros"
2026-11-05 00:07:58.840104+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:54  
2026-11-05 00:07:58.840906+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:54  Concurrency: 1 threads (target='dev')
2026-11-05 00:07:58.841624+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:54  
2026-11-05 00:07:58.842336+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:54  1 of 37 START sql view model main.stg_commits .................................. [RUN]
2026-11-05 00:07:58.843142+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  1 of 37 OK created sql view model main.stg_commits ............................. [[32mOK[0m in 0.11s]
2026-11-05 00:07:58.844054+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  2 of 37 START sql view model main.stg_pr_reviews ............................... [RUN]
2026-11-05 00:07:58.844903+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  2 of 37 OK created sql view model main.stg_pr_reviews .......................... [[32mOK[0m in 0.04s]
2026-11-05 00:07:58.845779+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  3 of 37 START sql view model main.stg_pull_requests ............................ [RUN]
2026-11-05 00:07:58.846507+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  3 of 37 OK created sql view model main.stg_pull_requests ....................... [[32mOK[0m in 0.04s]
2026-11-05 00:07:58.847353+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  4 of 37 START sql view model main.stg_releases ................................. [RUN]
2026-11-05 00:07:58.848248+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  4 of 37 OK created sql view model main.stg_releases ............................ [[32mOK[0m in 0.04s]
2026-11-05 00:07:58.849263+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  5 of 37 START test not_null_stg_commits_repo ................................... [RUN]
2026-11-05 00:07:58.850063+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  5 of 37 PASS not_null_stg_commits_repo ......................................... [[32mPASS[0m in 0.06s]
2026-11-05 00:07:58.850912+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  6 of 37 START test not_null_stg_commits_sha .................................... [RUN]
2026-11-05 00:07:58.851971+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  6 of 37 PASS not_null_stg_commits_sha .......................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.852884+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  7 of 37 START test unique_stg_commits_repo_sha ................................. [RUN]
2026-11-05 00:07:58.853616+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  7 of 37 PASS unique_stg_commits_repo_sha ....................................... [[32mPASS[0m in 0.04s]
2026-11-05 00:07:58.854395+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  8 of 37 START test accepted_values_stg_pr_reviews_state__APPROVED__CHANGES_REQUESTED__COMMENTED__DISMISSED  [RUN]
2026-11-05 00:07:58.855308+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  8 of 37 PASS accepted_values_stg_pr_reviews_state__APPROVED__CHANGES_REQUESTED__COMMENTED__DISMISSED  [[32mPASS[0m in 0.08s]
2026-11-05 00:07:58.856049+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  9 of 37 START test not_null_stg_pr_reviews_id .................................. [RUN]
2026-11-05 00:07:58.856926+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  9 of 37 PASS not_null_stg_pr_reviews_id ........................................ [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.857737+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  10 of 37 START test not_null_stg_pr_reviews_pr_number .......................... [RUN]
2026-11-05 00:07:58.858594+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  10 of 37 PASS not_null_stg_pr_reviews_pr_number ................................ [[32mPASS[0m in 0.06s]
2026-11-05 00:07:58.859646+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  11 of 37 START test not_null_stg_pr_reviews_repo ............................... [RUN]
2026-11-05 00:07:58.860534+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  11 of 37 PASS not_null_stg_pr_reviews_repo ..................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.861337+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  12 of 37 START test unique_stg_pr_reviews_repo_id .............................. [RUN]
2026-11-05 00:07:58.862226+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  12 of 37 PASS unique_stg_pr_reviews_repo_id .................................... [[32mPASS[0m in 0.05s]
2026-11-05 00:07:58.863009+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  13 of 37 START test accepted_values_stg_pull_requests_state__open__closed ...... [RUN]
2026-11-05 00:07:58.863895+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  13 of 37 PASS accepted_values_stg_pull_requests_state__open__closed ............ [[32mPASS[0m in 0.04s]
2026-11-05 00:07:58.864634+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  14 of 37 START test assert_pr_not_closed_before_created ........................ [RUN]
2026-11-05 00:07:58.865528+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  14 of 37 PASS assert_pr_not_closed_before_created .............................. [[32mPASS[0m in 0.04s]
2026-11-05 00:07:58.866352+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  15 of 37 START test assert_review_not_before_pr_created ........................ [RUN]
2026-11-05 00:07:58.867188+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  15 of 37 PASS assert_review_not_before_pr_created .............................. [[32mPASS[0m in 0.08s]
2026-11-05 00:07:58.868081+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  16 of 37 START test not_null_stg_pull_requests_number .......................... [RUN]
2026-11-05 00:07:58.868805+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  16 of 37 PASS not_null_stg_pull_requests_number ................................ [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.869672+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  17 of 37 START test not_null_stg_pull_requests_repo ............................ [RUN]
2026-11-05 00:07:58.870373+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  17 of 37 PASS not_null_stg_pull_requests_repo .................................. [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.871194+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  18 of 37 START test relationships_stg_pr_reviews_repo_pr_number__repo_number__ref_stg_pull_requests_  [RUN]
2026-11-05 00:07:58.872384+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  18 of 37 PASS relationships_stg_pr_reviews_repo_pr_number__repo_number__ref_stg_pull_requests_  [[32mPASS[0m in 0.09s]
2026-11-05 00:07:58.873125+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  19 of 37 START test unique_stg_pull_requests_repo_number ....................... [RUN]
2026-11-05 00:07:58.873922+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  19 of 37 PASS unique_stg_pull_requests_repo_number ............................. [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.875033+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  20 of 37 START test not_null_stg_releases_id ................................... [RUN]
2026-11-05 00:07:58.875833+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  20 of 37 PASS not_null_stg_releases_id ......................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.876674+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:55  21 of 37 START test not_null_stg_releases_repo ................................. [RUN]
2026-11-05 00:07:58.877886+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  21 of 37 PASS not_null_stg_releases_repo ....................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.878834+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  22 of 37 START test unique_stg_releases_repo_id ................................ [RUN]
2026-11-05 00:07:58.879725+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  22 of 37 PASS unique_stg_releases_repo_id ...................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.880991+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  23 of 37 START sql view model main.fct_pull_requests ........................... [RUN]
2026-11-05 00:07:58.881768+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  23 of 37 OK created sql view model main.fct_pull_requests ...................... [[32mOK[0m in 0.04s]
2026-11-05 00:07:58.882669+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  24 of 37 START sql view model main.fct_releases ................................ [RUN]
2026-11-05 00:07:58.883433+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  24 of 37 OK created sql view model main.fct_releases ........................... [[32mOK[0m in 0.04s]
2026-11-05 00:07:58.884220+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  25 of 37 START test not_null_fct_pull_requests_number .......................... [RUN]
2026-11-05 00:07:58.885006+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  25 of 37 PASS not_null_fct_pull_requests_number ................................ [[32mPASS[0m in 0.13s]
2026-11-05 00:07:58.885858+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  26 of 37 START test not_null_fct_pull_requests_repo ............................ [RUN]
2026-11-05 00:07:58.886708+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  26 of 37 PASS not_null_fct_pull_requests_repo .................................. [[32mPASS[0m in 0.12s]
2026-11-05 00:07:58.887553+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  27 of 37 START test unique_fct_pull_requests_repo_number ....................... [RUN]
2026-11-05 00:07:58.888339+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  27 of 37 PASS unique_fct_pull_requests_repo_number ............................. [[32mPASS[0m in 0.10s]
2026-11-05 00:07:58.889169+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  28 of 37 START test not_null_fct_releases_id ................................... [RUN]
2026-11-05 00:07:58.889872+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  28 of 37 PASS not_null_fct_releases_id ......................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.890606+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  29 of 37 START test not_null_fct_releases_repo ................................. [RUN]
2026-11-05 00:07:58.891456+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  29 of 37 PASS not_null_fct_releases_repo ....................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.892216+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  30 of 37 START test unique_fct_releases_repo_id ................................ [RUN]
2026-11-05 00:07:58.893054+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  30 of 37 PASS unique_fct_releases_repo_id ...................................... [[32mPASS[0m in 0.03s]
2026-11-05 00:07:58.893895+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  31 of 37 START sql view model main.mart_repo_monthly ........................... [RUN]
2026-11-05 00:07:58.894757+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  31 of 37 OK created sql view model main.mart_repo_monthly ...................... [[32mOK[0m in 0.05s]
2026-11-05 00:07:58.895733+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  32 of 37 START test not_null_mart_repo_monthly_month ........................... [RUN]
2026-11-05 00:07:58.896503+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  32 of 37 PASS not_null_mart_repo_monthly_month ................................. [[32mPASS[0m in 0.30s]
2026-11-05 00:07:58.897300+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:56  33 of 37 START test not_null_mart_repo_monthly_repo ............................ [RUN]
2026-11-05 00:07:58.898214+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  33 of 37 PASS not_null_mart_repo_monthly_repo .................................. [[32mPASS[0m in 0.29s]
2026-11-05 00:07:58.899014+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  34 of 37 START test unique_mart_repo_monthly_repo_month ........................ [RUN]
2026-11-05 00:07:58.899904+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  34 of 37 PASS unique_mart_repo_monthly_repo_month .............................. [[32mPASS[0m in 0.25s]
2026-11-05 00:07:58.900645+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  35 of 37 START sql view model main.mart_health_inputs .......................... [RUN]
2026-11-05 00:07:58.901460+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  35 of 37 OK created sql view model main.mart_health_inputs ..................... [[32mOK[0m in 0.06s]
2026-11-05 00:07:58.902314+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  36 of 37 START test not_null_mart_health_inputs_repo ........................... [RUN]
2026-11-05 00:07:58.903509+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  36 of 37 PASS not_null_mart_health_inputs_repo ................................. [[32mPASS[0m in 0.30s]
2026-11-05 00:07:58.904252+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:57  37 of 37 START test unique_mart_health_inputs_repo ............................. [RUN]
2026-11-05 00:07:58.905107+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:58  37 of 37 PASS unique_mart_health_inputs_repo ................................... [[32mPASS[0m in 0.24s]
2026-11-05 00:07:58.905851+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:58  
2026-11-05 00:07:58.906694+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,"[0m00:07:58  Finished running 29 data tests, 8 view models in 0 hours 0 minutes and 3.47 seconds (3.47s)."
2026-11-05 00:07:58.907424+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:58  
2026-11-05 00:07:58.908238+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:58  [32mCompleted successfully[0m
2026-11-05 00:07:58.909366+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:58  
2026-11-05 00:07:58.910190+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,[0m00:07:58  Done. PASS=37 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=37
2026-11-05 00:07:58.910990+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,dbt build passed: all models built and all tests passed
2026-11-05 00:07:58.913831+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-7d75-72fa-8c76-2be6d7a22d55,Finished in state Completed()
2026-11-05 00:07:59.441897+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] scikit-learn/scikit-learn commits: 3364 ids in files | 3364 in raw_commits | 0 missing
2026-11-05 00:07:59.448135+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] scikit-learn/scikit-learn commits: 3364 raw rows | 3364 rows in stg_commits
2026-11-05 00:07:59.453139+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] dask/dask commits: 1371 ids in files | 1371 in raw_commits | 0 missing
2026-11-05 00:07:59.456429+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] dask/dask commits: 1371 raw rows | 1371 rows in stg_commits
2026-11-05 00:07:59.463185+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] plotly/plotly.py commits: 2831 ids in files | 2831 in raw_commits | 0 missing
2026-11-05 00:07:59.468856+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] plotly/plotly.py commits: 2831 raw rows | 2831 rows in stg_commits
2026-11-05 00:07:59.666742+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] scikit-learn/scikit-learn pulls: 6400 ids in files | 6400 in raw_pull_requests | 0 missing
2026-11-05 00:07:59.673883+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] scikit-learn/scikit-learn pulls: 6400 raw rows | 6400 rows in stg_pull_requests
2026-11-05 00:07:59.677517+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] dask/dask pulls: 1500 ids in files | 1500 in raw_pull_requests | 0 missing
2026-11-05 00:07:59.680912+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] dask/dask pulls: 1500 raw rows | 1500 rows in stg_pull_requests
2026-11-05 00:07:59.683571+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] plotly/plotly.py pulls: 900 ids in files | 900 in raw_pull_requests | 0 missing
2026-11-05 00:07:59.686665+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] plotly/plotly.py pulls: 900 raw rows | 900 rows in stg_pull_requests
2026-11-05 00:08:00.146027+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] scikit-learn/scikit-learn reviews: 25828 ids in files | 25828 in raw_pr_reviews | 0 missing
2026-11-05 00:08:00.186409+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] scikit-learn/scikit-learn reviews: 25828 raw rows | 25828 rows in stg_pr_reviews
2026-11-05 00:08:00.195202+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] dask/dask reviews: 2857 ids in files | 2857 in raw_pr_reviews | 0 missing
2026-11-05 00:08:00.209908+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] dask/dask reviews: 2857 raw rows | 2857 rows in stg_pr_reviews
2026-11-05 00:08:00.213390+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] plotly/plotly.py reviews: 1822 ids in files | 1822 in raw_pr_reviews | 0 missing
2026-11-05 00:08:00.223039+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] plotly/plotly.py reviews: 1822 raw rows | 1822 rows in stg_pr_reviews
2026-11-05 00:08:00.241427+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] scikit-learn/scikit-learn releases: 51 ids in files | 51 in raw_releases | 0 missing
2026-11-05 00:08:00.248426+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] scikit-learn/scikit-learn releases: 51 raw rows | 51 rows in stg_releases
2026-11-05 00:08:00.250277+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] dask/dask releases: 44 ids in files | 44 in raw_releases | 0 missing
2026-11-05 00:08:00.254946+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] dask/dask releases: 44 raw rows | 44 rows in stg_releases
2026-11-05 00:08:00.256612+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[A] plotly/plotly.py releases: 109 ids in files | 109 in raw_releases | 0 missing
2026-11-05 00:08:00.262867+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[B] plotly/plotly.py releases: 109 raw rows | 109 rows in stg_releases
2026-11-05 00:08:00.504518+00:00,30,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,"[C] dask/dask: 0 commits in 2026-10-01, verified on GitHub, allowed"
2026-11-05 00:08:00.590345+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[OUTLIER] dask/dask time to merge (hours): cutoff = Q3 + 3*IQR = 285.4 | 73 of 884 flagged (8.3%)
2026-11-05 00:08:00.592115+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=10812 | hours_to_merge=5166.0
2026-11-05 00:08:00.593063+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=11118 | hours_to_merge=3851.8
2026-11-05 00:08:00.594090+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=12057 | hours_to_merge=3216.0
2026-11-05 00:08:00.595030+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=12010 | hours_to_merge=2839.7
2026-11-05 00:08:00.596053+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=12002 | hours_to_merge=2779.1
2026-11-05 00:08:00.596876+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=11965 | hours_to_merge=2764.7
2026-11-05 00:08:00.597805+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=12024 | hours_to_merge=2319.5
2026-11-05 00:08:00.598592+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=11128 | hours_to_merge=2251.5
2026-11-05 00:08:00.599485+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=12041 | hours_to_merge=2251.2
2026-11-05 00:08:00.600376+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=11875 | hours_to_merge=2229.3
2026-11-05 00:08:00.602913+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[OUTLIER] plotly/plotly.py time to merge (hours): cutoff = Q3 + 3*IQR = 986.5 | 53 of 471 flagged (11.3%)
2026-11-05 00:08:00.604050+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5232 | hours_to_merge=11797.0
2026-11-05 00:08:00.605127+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5311 | hours_to_merge=10237.4
2026-11-05 00:08:00.605978+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5262 | hours_to_merge=10234.3
2026-11-05 00:08:00.606969+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5310 | hours_to_merge=10220.5
2026-11-05 00:08:00.607817+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5285 | hours_to_merge=9821.6
2026-11-05 00:08:00.608785+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5374 | hours_to_merge=7060.2
2026-11-05 00:08:00.609636+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5333 | hours_to_merge=6310.5
2026-11-05 00:08:00.610590+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=4949 | hours_to_merge=4486.3
2026-11-05 00:08:00.611511+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=5393 | hours_to_merge=4225.1
2026-11-05 00:08:00.612414+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=4958 | hours_to_merge=4032.4
2026-11-05 00:08:00.614948+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[OUTLIER] scikit-learn/scikit-learn time to merge (hours): cutoff = Q3 + 3*IQR = 769.1 | 363 of 3363 flagged (10.8%)
2026-11-05 00:08:00.616183+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=28464 | hours_to_merge=18651.3
2026-11-05 00:08:00.617182+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=29026 | hours_to_merge=16646.3
2026-11-05 00:08:00.618033+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=28760 | hours_to_merge=16489.8
2026-11-05 00:08:00.618981+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=29532 | hours_to_merge=15041.9
2026-11-05 00:08:00.619838+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=29499 | hours_to_merge=15034.5
2026-11-05 00:08:00.620761+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=29641 | hours_to_merge=13715.5
2026-11-05 00:08:00.621547+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=28043 | hours_to_merge=12980.6
2026-11-05 00:08:00.622446+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=29661 | hours_to_merge=12292.6
2026-11-05 00:08:00.623363+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=30869 | hours_to_merge=12027.8
2026-11-05 00:08:00.624261+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    number=29155 | hours_to_merge=11800.7
2026-11-05 00:08:00.779128+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[OUTLIER] dask/dask weekly commits: cutoff = Q3 + 3*IQR = 46.2 | 2 of 130 flagged (1.5%)
2026-11-05 00:08:00.780790+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    week=2024-01-08 00:00:00 | commits=77.0 | bot commits: 0
2026-11-05 00:08:00.781946+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    week=2024-01-15 00:00:00 | commits=75.0 | bot commits: 0
2026-11-05 00:08:00.784329+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[OUTLIER] plotly/plotly.py weekly commits: cutoff = Q3 + 3*IQR = 93.0 | 1 of 145 flagged (0.7%)
2026-11-05 00:08:00.785510+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    week=2024-10-21 00:00:00 | commits=98.0 | bot commits: 0
2026-11-05 00:08:00.787726+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[OUTLIER] scikit-learn/scikit-learn weekly commits: cutoff = Q3 + 3*IQR = 53.0 | 1 of 149 flagged (0.7%)
2026-11-05 00:08:00.788861+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    week=2025-10-06 00:00:00 | commits=83.0 | bot commits: 0
2026-11-05 00:08:00.789750+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,"[OUTLIER] Decision: KEEP all flagged records. They are real events, not errors (dbt timeline tests already rule out impossible dates), Task 5 uses medians and rates that are robust to extremes, and dropping slow PRs would make repos look faster than they are."
2026-11-05 00:08:01.076306+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,[STATS] Per-repo descriptive statistics (durations in hours):
2026-11-05 00:08:01.082394+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,                         repo  median_first_review_h  p90_first_review_h  median_merge_h  p90_merge_h  commits_per_week  releases_per_year
2026-11-05 00:08:01.083293+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,                    dask/dask                   12.3               211.5            12.3        216.8               9.2               15.5
2026-11-05 00:08:01.084265+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,             plotly/plotly.py                   16.1               693.2            41.3       1130.1              19.0               10.2
2026-11-05 00:08:01.085084+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,    scikit-learn/scikit-learn                   13.1               275.2            36.6        837.5              22.7                5.3
2026-11-05 00:08:01.107066+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,All completeness checks passed
2026-11-05 00:08:01.110934+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-a6c2-7567-b45d-7897bf315096,Finished in state Completed()
2026-11-05 00:08:01.488988+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,"[RANKING] Health scores (z-score units, higher = healthier):"
2026-11-05 00:08:01.493113+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,     rank                      repo  health_score  responsiveness_score  throughput_score  activity_score  backlog_score  release_cadence_score
2026-11-05 00:08:01.494170+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,        1                 dask/dask         0.320                 0.127             1.062          -1.154          0.254                  1.011
2026-11-05 00:08:01.495281+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,        2          plotly/plotly.py        -0.136                -0.890            -0.342           0.617          0.848                 -0.023
2026-11-05 00:08:01.496123+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,        3 scikit-learn/scikit-learn        -0.184                 0.764            -0.720           0.537         -1.103                 -0.988
2026-11-05 00:08:01.497088+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,Wrote table health_scores to packages.duckdb
2026-11-05 00:08:01.499723+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-af58-74c6-8e37-0677a75858b9,Finished in state Completed()
2026-11-05 00:08:04.948014+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-b0dc-7046-86fa-eed68b190b30,Saved plots/dimension_profile.png
2026-11-05 00:08:04.950312+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-b0dc-7046-86fa-eed68b190b30,Saved plots/monthly_trends.png
2026-11-05 00:08:04.951112+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-b0dc-7046-86fa-eed68b190b30,Saved plots/relationship.png
2026-11-05 00:08:04.954248+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,01a1a908-b0dc-7046-86fa-eed68b190b30,Finished in state Completed()
2026-11-05 00:08:04.955134+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Flow finished | API odometer: 169 requests this run
2026-11-05 00:08:05.755005+00:00,20,188d25da-6188-43d0-bd90-94ce8b0b217a,,Finished in state Completed()
