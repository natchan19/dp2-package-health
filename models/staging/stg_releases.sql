select
    repo,
    id,
    payload->>'tag_name'                      as tag_name,
    (payload->>'published_at')::TIMESTAMPTZ   as published_at,
    (payload->>'prerelease')::BOOLEAN         as prerelease
from {{ source('raw', 'raw_releases') }}
where (payload->>'draft')::BOOLEAN IS FALSE
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1