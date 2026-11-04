-- FAILS if any review was submitted before its PR existed
select r.repo, r.id, r.pr_number, r.submitted_at, p.created_at
from {{ ref('stg_pr_reviews') }} r
join {{ ref('stg_pull_requests') }} p
  on r.repo = p.repo and r.pr_number = p.number
where r.submitted_at < p.created_at