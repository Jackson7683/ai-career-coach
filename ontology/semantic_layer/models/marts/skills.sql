-- Skill taxonomy (seed taxonomy until the Neo4j skill graph, P2-2).
select
    skill_key,
    skill_name,
    skill_category,
    industry_sector as skill_sector,
    taxonomy_source
from {{ source('warehouse', 'dim_skills') }}
