-- Step 1: PRs created in the window
with prs as (
    select * from {{ ref('stg_pull_requests') }}
    where created_at >= '2024-01-01'
),

-- Step 2: "run time" = newest fetched_at (README rule)
run_time as (
    select max(fetched_at)::TIMESTAMPTZ as run_at
    from {{ source('raw', 'raw_pull_requests') }}
),

-- Step 3: one row per PR summarizing its REAL reviews (no bots, no self-reviews)
human_reviews as (
    select
        r.repo,
        r.pr_number,
        min(r.submitted_at)            as first_review_at,
        bool_or(r.state = 'APPROVED')  as has_approving_review
    from {{ ref('stg_pr_reviews') }} r
    join prs p
      on r.repo = p.repo and r.pr_number = p.number
    where not r.is_bot
      and r.reviewer_login is distinct from p.author_login
    group by r.repo, r.pr_number
)

-- Step 4: put it all together
select
    p.repo,
    p.number,
    p.author_login,
    p.is_bot,
    p.state,
    p.created_at,
    p.updated_at,
    p.closed_at,
    p.merged_at,

    -- flags
    p.merged_at is not null                                         as is_merged,
    p.state = 'closed' and p.merged_at is null                      as is_closed_unmerged,
    p.state = 'open'                                                as is_open,

    -- reviews
    hr.first_review_at,
    date_diff('second', p.created_at, hr.first_review_at) / 3600.0  as hours_to_first_review,
    coalesce(
        date_diff('second', p.created_at, hr.first_review_at) / 3600.0 <= 168,
        false
    )                                                               as reviewed_within_7d,
    coalesce(hr.has_approving_review, false)                        as has_approving_review,

    -- durations
    date_diff('second', p.created_at, p.merged_at) / 3600.0         as hours_to_merge,
    date_diff('second', p.created_at, p.closed_at) / 3600.0         as hours_to_close,

    -- stale = open AND untouched for 180+ days before run time
    p.state = 'open' and p.updated_at < rt.run_at - interval '180 days' as is_stale

from prs p
left join human_reviews hr
  on p.repo = hr.repo and p.number = hr.pr_number
cross join run_time rt