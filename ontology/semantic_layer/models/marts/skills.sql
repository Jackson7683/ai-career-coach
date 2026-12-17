-- Warehouse skill vocabulary (pipelines' seed taxonomy, the JD-side vocabulary).
select
    skill_key,
    skill_name,
    skill_category,
    industry_sector as skill_sector,
    taxonomy_source
from {{ source('warehouse', 'dim_skills') }}
