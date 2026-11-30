-- Technical reconciliation: rolling receipts up to PO grain must not lose or double any quantity.
-- Both sides are SUMs of quantity (we protect units received, not row counts).
-- IS DISTINCT FROM, not !=: if either SUM is NULL (e.g. empty table), != would silently pass.

with bronze as (
    select sum(quantity_received) as bronze_qty_received
    from {{ ref('bronze_receipts') }}
),

gold as (
    select sum(total_quantity_received) as gold_qty_received
    from {{ ref('gold_po_receipts') }}
)

select *
from bronze, gold
where bronze_qty_received is distinct from gold_qty_received