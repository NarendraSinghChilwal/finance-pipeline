
-- Gold: receipts rolled up to PO grain, for the 3-way match.
-- Grain: one row per PO, INCLUDING POs with no receipt (received = 0), so an invoice
-- against an undelivered PO still joins and shows up as "billed, not received".
-- Receipts are aggregated BEFORE the join to prevent fan-out if a PO has several deliveries.

with receipts_per_po as (
    select
        po_id,
        count(*)                as receipt_count,
        sum(quantity_received)  as total_quantity_received,
        min(receipt_date)       as first_receipt_date,
        max(receipt_date)       as last_receipt_date,
        max(_loaded_at)         as last_loaded_at
    from {{ ref('bronze_receipts') }}
    group by po_id
)

select
    p.po_id,
    coalesce(r.receipt_count, 0)           as receipt_count,            -- 0 = nothing delivered
    coalesce(r.total_quantity_received, 0) as total_quantity_received,  -- 0, not NULL: a fact, not unknown
    r.first_receipt_date,                                               -- NULL when nothing delivered
    r.last_receipt_date,
    r.last_loaded_at
from {{ ref('bronze_purchase_orders') }} p
left join receipts_per_po r
    on p.po_id = r.po_id