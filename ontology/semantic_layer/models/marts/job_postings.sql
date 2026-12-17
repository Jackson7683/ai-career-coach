-- One row per tracked job posting, with its company and an `is_active` flag.
--
-- "Active" = still listed on its board. Each successful fetch of a board bumps
-- `last_seen_at` on every posting it lists, so a posting goes inactive only when
-- its board kept answering (newer postings from the same board were seen) for
-- `active_posting_window_days` without it. Outages never close a job: when the
-- ATS API is down, a fetch fails or our pipeline stops, nothing on that board is
-- seen, the board's newest sighting doesn't move, and its postings stay active.
-- The one other way out: the registry paused the board after repeated 404s
-- (dim_companies.is_active = false for that board), i.e. the board itself is gone.
with board_latest as (
    select
        source,
        coalesce(board_token, company_key) as board,
        max(last_seen_at) as board_seen_at
    from {{ source('warehouse', 'fact_job_postings') }}
    group by 1, 2
),

paused_boards as (
    select ats_provider, board_token
    from {{ source('warehouse', 'dim_companies') }}
    where not is_active and board_token is not null
),

flagged as (
    select
        f.posting_key,
        case
            when pb.board_token is not null then false
            when f.last_seen_at >= {{ dbt.dateadd('day', -1 * var('active_posting_window_days'), 'bl.board_seen_at') }}
                then true
            else false
        end as is_active
    from {{ source('warehouse', 'fact_job_postings') }} as f
    inner join board_latest as bl
        on bl.source = f.source and bl.board = coalesce(f.board_token, f.company_key)
    left join paused_boards as pb
        on pb.ats_provider = f.source and lower(pb.board_token) = lower(f.board_token)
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
    case when a.is_active then 1 else 0 end as is_active_int,
    a.is_active
from {{ source('warehouse', 'fact_job_postings') }} as f
inner join flagged as a
    on a.posting_key = f.posting_key
left join {{ source('warehouse', 'dim_companies') }} as c
    on c.company_key = f.company_key
