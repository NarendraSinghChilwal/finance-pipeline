-- Gold: invoice exceptions (finance work queue).
-- Grain: one row per (invoice_id, exception_type). Clean invoices produce no rows.
-- Each rule is one SELECT. Where one problem is a symptom of another, the rule is defined so they
-- don't overlap (report the root cause only). Independent problems may both appear for one invoice.
-- Rules that compare PO values require po_id is not null: no-PO invoices are caught by rule 1.
-- Late / partial payment rules come after Kafka (Phase 5).

with m as (
    select * from {{ ref('gold_three_way_match') }}
)

-- 1. Invoice references no PO
select
    invoice_id,
    supplier_id,
    'NO_PO'                                             as exception_type,
    'Invoice references no purchase order'              as exception_detail
from m
where po_id is null

union all

-- 2. Invoice against a cancelled PO
select invoice_id, supplier_id, 'CANCELLED_PO',
       'PO ' || po_id || ' is CANCELLED'
from m
where po_id is not null
  and po_status = 'CANCELLED'

union all

-- 3. PO exists, nothing received ("billed, not delivered").
--    Cancelled POs excluded: no delivery is expected for them, so rule 2 is the root cause.
select invoice_id, supplier_id, 'NOTHING_RECEIVED',
       'Ordered ' || ordered_quantity || ', received 0'
from m
where po_id is not null
  and total_quantity_received = 0
  and po_status != 'CANCELLED'

union all

-- 4. Something received, but not the ordered quantity (partial or over-delivery).
--    received > 0 so it never overlaps with rule 3.
select invoice_id, supplier_id, 'QUANTITY_MISMATCH',
       'Ordered ' || ordered_quantity || ', received ' || total_quantity_received
from m
where po_id is not null
  and total_quantity_received > 0
  and total_quantity_received != ordered_quantity

union all

-- 5. Invoice amount differs from the PO line total beyond the agreed tolerance.
--    Same currency only: amounts in different currencies can't be compared, so rule 6 is the root cause.
select invoice_id, supplier_id, 'AMOUNT_MISMATCH',
       'Invoiced ' || invoice_amount || ' vs PO line total ' || line_total || ' ' || invoice_currency
from m
where po_id is not null
  and invoice_currency = po_currency
  and abs(invoice_amount - line_total) > {{ var('amount_tolerance') }}

union all

-- 6. Invoice billed in a different currency from the PO
select invoice_id, supplier_id, 'CURRENCY_MISMATCH',
       'Invoiced in ' || invoice_currency || ', PO in ' || po_currency
from m
where po_id is not null
  and invoice_currency != po_currency

union all

-- 7. Invoice submitted more than once (Silver kept the first; count preserved for this rule)
select invoice_id, supplier_id, 'DUPLICATE_SUBMISSION',
       'Submitted ' || submission_count || ' times'
from m
where submission_count > 1

union all

-- 8. Supplier bank account changed after the invoice was raised (payment-redirection fraud signal)
select invoice_id, supplier_id, 'BANK_CHANGED_SINCE_INVOICE',
       'Bank at invoice ' || bank_account_at_invoice || ', now ' || bank_account_current
from m
where bank_changed_since_invoice

union all

-- 9. Invoice dated before the supplier was set up (no supplier version covers the invoice date)
select invoice_id, supplier_id, 'INVOICE_BEFORE_SUPPLIER_SETUP',
       'Invoice dated ' || invoice_date || ', before supplier setup'
from m
where invoice_before_supplier_setup
