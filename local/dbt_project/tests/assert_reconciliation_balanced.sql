-- KPI: rows in = rows loaded + rows rejected (+ exact duplicates removed), for every table.
-- Any row returned here is an unexplained difference and fails the test.
select *
from {{ source('dq', 'reconciliation') }}
where unexplained_diff is null or unexplained_diff <> 0
