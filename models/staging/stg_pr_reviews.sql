select
    repo,
    id,
    string_split(payload->>'pull_request_url', '/')[-1]::BIGINT  as pr_number,
    payload->'user'->>'login'                                    as reviewer_login,
    payload->>'state'                                            as state,
    (payload->>'submitted_at')::TIMESTAMPTZ                      as submitted_at,
    coalesce(
        (payload->'user'->>'type') = 'Bot'                       
        or (payload->'user'->>'login') like '%[bot]',         
        false
    )                                                            as is_bot
from {{ source('raw', 'raw_pr_reviews') }}
where (payload->>'state') != 'PENDING'                          
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1