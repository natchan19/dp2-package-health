-- ===== SETUP: run time + empty grid =====
with run_time as (
    select max(fetched_at) as run_at
    from {{ source('raw', 'raw_pull_requests') }}
),

months as (
    select unnest(generate_series(
        timestamp '2024-01-01',
        date_trunc('month', run_at),
        interval 1 month
    ))::DATE as month
    from run_time
),

repos as (
    select distinct repo from {{ ref('stg_pull_requests') }}
),

spine as (
    select repos.repo, months.month
    from repos cross join months
),

-- ===== COUNT EACH EVENT IN THE MONTH IT HAPPENED =====

-- PRs OPENED that month (bucket by created_at)
opened as (
    select
        repo,
        date_trunc('month', created_at)::DATE                 as month,
        count(*)                                              as prs_opened,
        median(hours_to_first_review)                         as median_first_review_hours,
        count(distinct author_login) filter (where not is_bot) as active_contributors
    from {{ ref('fct_pull_requests') }}
    group by repo, month
),

-- PRs MERGED that month (bucket by merged_at)
merged as (
    select
        repo,
        date_trunc('month', merged_at)::DATE                  as month,
        count(*)                                              as prs_merged,
        median(hours_to_merge)                                as median_merge_hours
    from {{ ref('fct_pull_requests') }}
    where is_merged
    group by repo, month
),

-- PRs CLOSED WITHOUT MERGING that month (bucket by closed_at)
closed_unmerged as (
    select
        repo,
        date_trunc('month', closed_at)::DATE                  as month,
        count(*)                                              as prs_closed_unmerged
    from {{ ref('fct_pull_requests') }}
    where is_closed_unmerged
    group by repo, month
),

-- COMMITS that month (bucket by committed_at)
commits as (
    select
        repo,
        date_trunc('month', committed_at)::DATE               as month,
        count(*)                                              as commits
    from {{ ref('stg_commits') }}
    group by repo, month
)

-- ===== FILL THE GRID =====
select
    s.repo,
    s.month,

    coalesce(o.prs_opened, 0)                                 as prs_opened,
    coalesce(m.prs_merged, 0)                                 as prs_merged,
    coalesce(c.prs_closed_unmerged, 0)                        as prs_closed_unmerged,

    coalesce(m.prs_merged, 0)::DOUBLE
        / nullif(coalesce(m.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0), 0)
                                                              as merge_ratio,

    o.median_first_review_hours,
    m.median_merge_hours,

    coalesce(cm.commits, 0)                                   as commits,
    coalesce(o.active_contributors, 0)                        as active_contributors,

    s.month = date_trunc('month', rt.run_at)::DATE            as is_partial_month

from spine s
left join opened          o  on s.repo = o.repo  and s.month = o.month
left join merged          m  on s.repo = m.repo  and s.month = m.month
left join closed_unmerged c  on s.repo = c.repo  and s.month = c.month
left join commits         cm on s.repo = cm.repo and s.month = cm.month
cross join run_time rt
order by s.repo, s.month