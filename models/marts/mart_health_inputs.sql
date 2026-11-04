-- ===== SETUP =====
with run_time as (
    select max(fetched_at) as run_at
    from {{ source('raw', 'raw_pull_requests') }}
),

window_len as (
    select date_diff('day', timestamp '2024-01-01', run_at) as days_in_window
    from run_time
),

repos as (
    select distinct repo from {{ ref('stg_pull_requests') }}
),

-- ===== ONE STEP PER SOURCE TABLE =====

-- Activity: total commits in the window
commit_stats as (
    select repo, count(*) as total_commits
    from {{ ref('stg_commits') }}
    where committed_at >= '2024-01-01'
    group by repo
),

-- Activity trend: slope of monthly commits (complete months only)
-- commit_trend_pct = slope / average month, so big and small repos are comparable
commit_trend as (
    select
        repo,
        regr_slope(commits, date_diff('month', date '2024-01-01', month)) as commit_trend,
        regr_slope(commits, date_diff('month', date '2024-01-01', month))
            / nullif(avg(commits), 0)                                     as commit_trend_pct
    from {{ ref('mart_repo_monthly') }}
    where not is_partial_month
    group by repo
),

-- Responsiveness, throughput, backlog: all from the PR fact table
pr_stats as (
    select
        f.repo,
        avg(f.reviewed_within_7d::INT)
            filter (where f.created_at <= rt.run_at - interval '7 days')  as pct_reviewed_within_7d,
        median(f.hours_to_first_review)                                    as median_hours_to_first_review,
        median(f.hours_to_merge)                                           as median_hours_to_merge,
        count(*) filter (where f.is_merged)::DOUBLE
            / nullif(count(*) filter (where f.is_merged or f.is_closed_unmerged), 0)
                                                                           as merge_rate,
        avg(f.is_stale::INT) filter (where f.is_open)                      as pct_open_stale
    from {{ ref('fct_pull_requests') }} f
    cross join run_time rt
    group by f.repo
),

-- Release cadence: releases in the window
release_stats as (
    select repo, count(*) as n_releases
    from {{ ref('fct_releases') }}
    group by repo
)

-- ===== ONE ROW PER REPO =====
select
    r.repo,
    coalesce(cs.total_commits, 0) / (w.days_in_window / 7.0)       as commits_per_week,
    ct.commit_trend,
    ct.commit_trend_pct,
    p.pct_reviewed_within_7d,
    p.median_hours_to_first_review,
    p.median_hours_to_merge,
    p.merge_rate,
    p.pct_open_stale,
    coalesce(rs.n_releases, 0) / (w.days_in_window / 365.25)       as releases_per_year
from repos r
left join commit_stats  cs on r.repo = cs.repo
left join commit_trend  ct on r.repo = ct.repo
left join pr_stats      p  on r.repo = p.repo
left join release_stats rs on r.repo = rs.repo
cross join window_len w
order by r.repo