select
    repo,
    id                                          as number,
    payload->'user'->>'login'                   as author_login,
    payload->>'state'                           as state,
    (payload->>'created_at')::TIMESTAMPTZ       as created_at,
    (payload->>'updated_at')::TIMESTAMPTZ       as updated_at,
    (payload->>'closed_at')::TIMESTAMPTZ        as closed_at,
    (payload->>'merged_at')::TIMESTAMPTZ        as merged_at,      
    coalesce(
        (payload->'user'->>'type') = 'Bot'             
        or (payload->'user'->>'login') like '%[bot]', 
        false
    )                                           as is_bot
from {{ source('raw', 'raw_pull_requests') }}
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1