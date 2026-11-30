-- Gold: 3-way match. Grain: ONE row per invoice (finance pays or holds invoices one at a time).
-- Puts the invoice, its PO (ordered), its receipts (arrived) and the supplier side by side.
-- Every join is LEFT and to-one: problem rows (no PO, nothing received) must survive so G3 can flag them,
-- and each joined table returns at most one row per invoice (no fan-out: 12,000 rows in, 12,000 out).
-- Facts only here; exception rules live in gold_invoice_exceptions.

select
    -- the invoice (what we're being charged)
    i.invoice_id,
    i.supplier_id,
    i.po_id,
    i.invoice_amount,
    i.invoice_currency,
    i.invoice_date,
    i.due_date,
    i.status                         as invoice_status,
    i.submission_count,

    -- the PO (what we ordered); NULL when the invoice has no PO
    p.quantity                       as ordered_quantity,
    p.unit_price,
    p.line_total,
    p.currency                       as po_currency,
    p.status                         as po_status,

    -- receipts (what arrived); 0 when the PO exists but nothing was delivered
    r.receipt_count,
    r.total_quantity_received,
    r.last_receipt_date,
    r.total_quantity_received * p.unit_price   as received_value,

    -- supplier AS OF the invoice date (terms and bank that applied when the invoice was raised)
    s_inv.bank_account               as bank_account_at_invoice,
    s_inv.payment_terms              as payment_terms_at_invoice,

    -- supplier NOW (where a payment would go today)
    s_now.bank_account               as bank_account_current,

    -- no supplier version covers the invoice date: invoice predates the supplier's setup
    s_inv.supplier_id is null                                   as invoice_before_supplier_setup,

    -- bank changed after the invoice was raised (only when the bank at invoice time is known;
    -- the unknown case is covered by invoice_before_supplier_setup, so nothing is silently skipped)
    coalesce(s_inv.bank_account != s_now.bank_account, false)   as bank_changed_since_invoice

from {{ ref('silver_invoices') }} i

left join {{ ref('bronze_purchase_orders') }} p
    on i.po_id = p.po_id

left join {{ ref('gold_po_receipts') }} r
    on i.po_id = r.po_id

-- point-in-time: half-open range, so exactly one version matches (even on the change day)
left join {{ ref('silver_suppliers') }} s_inv
    on  i.supplier_id  = s_inv.supplier_id
    and i.invoice_date >= s_inv.valid_from::date
    and (i.invoice_date < s_inv.valid_to::date or s_inv.valid_to is null)

-- current version: exactly one per supplier (tested in Silver)
left join {{ ref('silver_suppliers') }} s_now
    on  i.supplier_id = s_now.supplier_id
    and s_now.is_current