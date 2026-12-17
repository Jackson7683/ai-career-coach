-- One row per tracked job posting, with its company and an `is_active` flag.
with latest as (
    select max(last_seen_at) as max_seen_at
    from {{ source('warehouse', 'fact_job_postings') }}
)

select
    f.posting_key,
    f.company_key,
    c.company_name,
    c.ats_provider,
    f.source,
    f.title,
    f.country,
    f.industry_sector,
    f.work_mode,
    f.seniority_level,
    f.employment_type,
    f.skill_count,
    f.first_seen_date as posted_date,
    f.first_seen_at,
    f.last_seen_at,
    case when f.work_mode = 'remote' then 1 else 0 end as is_remote_int,
    case when f.work_mode = 'hybrid' then 1 else 0 end as is_hybrid_int,
    case when f.work_mode in ('remote', 'hybrid') then 1 else 0 end as is_remote_or_hybrid_int,
    case when f.last_seen_at >= {{ dbt.dateadd('day', -1 * var('active_posting_window_days'), 'l.max_seen_at') }}
         then 1 else 0 end as is_active_int,
    f.last_seen_at >= {{ dbt.dateadd('day', -1 * var('active_posting_window_days'), 'l.max_seen_at') }} as is_active
from {{ source('warehouse', 'fact_job_postings') }} as f
cross join latest as l
left join {{ source('warehouse', 'dim_companies') }} as c
    on c.company_key = f.company_key
