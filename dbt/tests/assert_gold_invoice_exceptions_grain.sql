-- Grain: one row per (invoice_id, exception_type). An invoice may have several different
-- exceptions, but the same exception twice would mean a rule fanned out or was duplicated.
-- Zero rows returned = pass.

select invoice_id, exception_type, count(*) as rows_found
from {{ ref('gold_invoice_exceptions') }}
group by invoice_id, exception_type
having count(*) > 1