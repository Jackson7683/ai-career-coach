-- One row per (posting, skill) the posting asks for. The posting's first-seen
-- date and active flag come along so demand measures need no extra join.
select
    {{ dbt.concat(['b.posting_key', "'|'", 'b.skill_key']) }} as demand_key,
    b.posting_key,
    b.skill_key,
    b.is_required,
    b.mention_count,
    p.posted_date as demand_date,
    p.is_active as posting_is_active,
    case when p.is_active then 1 else 0 end as is_active_int
from {{ source('warehouse', 'bridge_job_skills') }} as b
inner join {{ ref('job_postings') }} as p
    on p.posting_key = b.posting_key
