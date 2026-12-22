-- The OAA table's three measures are whole numbers and are cast to integers
-- (oaa and fielding_runs_prevented in mart_batter_season, success_rate_diff in
-- staging). If Savant ever sends decimals, DuckDB rounds them in those casts
-- without an error and the contract, which sees only the output type, passes.
-- Read the values before the cast: success_rate_diff from the source, because
-- staging already holds the rounded number.
with v as (
    select player_id, season, 'oaa' as metric, cast(oaa as {{ float_type() }}) as val
    from {{ ref("stg_savant__oaa") }}
    union all
    select player_id, season, 'fielding_runs_prevented', cast(fielding_runs_prevented as {{ float_type() }})
    from {{ ref("stg_savant__oaa") }}
    union all
    select player_id, season, 'success_rate_diff',
           cast(replace(diff_success_rate_formatted, '%', '') as {{ float_type() }})
    from {{ source("raw", "oaa") }}
)
select * from v where val <> round(val)
