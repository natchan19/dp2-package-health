-- Step 1: compute the gap for EVERY release (including pre-2024 ones)
with all_releases as (
    select
        repo,
        id,
        tag_name,
        published_at,
        prerelease,
        date_diff(
            'day',
            lag(published_at) over (partition by repo order by published_at),
            published_at
        ) as days_since_previous
    from {{ ref('stg_releases') }}
)

-- Step 2: THEN keep only the window
select
    repo,
    id,
    tag_name,
    published_at,
    prerelease as is_prerelease,
    days_since_previous
from all_releases
where published_at >= '2024-01-01'