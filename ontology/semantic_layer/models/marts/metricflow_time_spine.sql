-- One row per day, 2020-01-01 .. 2047-05-19 (10,000 days). Built from a digits
-- cross join instead of generate_series so it also runs on Redshift.
with digits as (
    select 0 as d union all select 1 union all select 2 union all select 3 union all select 4
    union all select 5 union all select 6 union all select 7 union all select 8 union all select 9
),

day_numbers as (
    select a.d + 10 * b.d + 100 * c.d + 1000 * e.d as n
    from digits as a
    cross join digits as b
    cross join digits as c
    cross join digits as e
)

select cast({{ dbt.dateadd('day', 'n', "cast('2020-01-01' as date)") }} as date) as date_day
from day_numbers
