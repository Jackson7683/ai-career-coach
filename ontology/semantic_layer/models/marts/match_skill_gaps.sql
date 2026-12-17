-- One row per (match run, posting skill) with whether the candidate covers it.
-- A gap is a required skill the candidate doesn't cover or has excluded.
select
    {{ dbt.concat(['g.match_run_key', "'|'", 'g.skill_key']) }} as match_skill_key,
    g.match_run_key,
    g.skill_key,
    g.skill_name,
    g.is_required,
    g.coverage,
    g.run_date as gap_date,
    case when g.is_required and g.coverage in ('missing', 'excluded') then 1 else 0 end as is_missing_int
from {{ source('warehouse', 'bridge_match_run_skills') }} as g
