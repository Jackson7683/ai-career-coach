-- One row per match run (a candidate scored against one posting).
select
    match_run_key,
    candidate_id,
    career_goal_id,
    posting_key,
    coalesce(job_track, 'unmapped') as job_track,
    match_score,
    ats_score,
    required_skill_count,
    missing_skill_count,
    scorer_version,
    run_at,
    run_date as match_date
from {{ source('warehouse', 'fact_match_runs') }}
