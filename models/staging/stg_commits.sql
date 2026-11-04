select
    repo,
    id                                                  as sha,
    payload->'author'->>'login'                         as author_login,
    (payload->'commit'->'author'->>'date')::TIMESTAMPTZ as committed_at,
    coalesce(
        (payload->'author'->>'type') = 'Bot'
        or (payload->'author'->>'login') like '%[bot]',
        false
    )                                                   as is_bot
from {{ source('raw', 'raw_commits') }}
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1