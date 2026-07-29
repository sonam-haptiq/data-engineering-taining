{{ config(materialized='table') }}

select
  t.trip_id,
  t.user_id,
  t.bike_id,
  b.bike_model,
  t.trip_cost,
  t.trip_duration_seconds / 60.0 as trip_minutes,
  sum(t.trip_cost) over (partition by t.bike_id) as total_cost_per_bike,
  sum(t.trip_duration_seconds) over (partition by t.bike_id) / 60.0 as total_minutes_per_bike,
  t.trip_at
from {{ source('greenwheel', 'raw_trips') }} as t
join {{ ref('stg_bikes') }} as b
  on t.bike_id = b.bike_id