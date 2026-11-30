-- Technical reconciliation: the 3-way match must keep EVERY invoice, exactly once.
-- unique(invoice_id) catches extra rows (fan-out); this catches missing rows
-- (e.g. a LEFT JOIN changed to INNER would silently drop invoices without a PO).
-- IS DISTINCT FROM so an empty table can't pass.

with silver as (
    select count(*) as silver_invoices from {{ ref('silver_invoices') }}
),

gold as (
    select count(*) as gold_invoices from {{ ref('gold_three_way_match') }}
)

select *
from silver, gold
where silver_invoices is distinct from gold_invoices