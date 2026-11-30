# Finance Reconciliation Pipeline -- Project Status & Handoff

Last updated: 2026-11-30. Read this first in any new chat, then continue from "Next steps".
No secrets live in this file or in git. Credentials are in `.env` (gitignored) and `~/.snowflake/` (outside the repo).

## What this project is
Synthetic finance reconciliation pipeline. Batch datasets (suppliers, purchase_orders, receipts, invoices) land in S3 and
load into Snowflake with COPY INTO. Payments arrive as a Kafka stream (MSK Serverless -> Python consumer -> Snowflake MERGE).
dbt builds Bronze -> Silver -> Gold on Snowflake (Gold = 3-way match PO <-> receipt <-> invoice, plus exception detection
against payments). Airflow orchestrates the data pipeline; GitHub Actions is a separate control plane for code CI/CD.
Terraform owns infrastructure. Goal: lead-level, production-patterned portfolio project for data engineering interviews.
Scope decision: transformation stays dbt on Snowflake. PySpark is deliberately out of scope (README "extensions" only).

## Phase status
| Phase | What | Status |
|---|---|---|
| 0 | Environment, git, gitignore, AWS budget alert | DONE |
| 1 | S3 bucket + IAM loader user (Terraform) | DONE |
| 3 | Synthetic data generator + data in S3 | DONE (pytest suite added, 24 tests) |
| 2 | Snowflake foundation (Terraform: warehouses, FINANCE_DEV, schemas, RBAC) | DONE (34 resources applied 2026-11-16, negative RBAC test passed) |
| 4 | Batch ingestion (S3 -> COPY INTO) | DONE (load proven 2026-11-16, idempotent; LOADER_SVC created) |
| 5 | Streaming (MSK Serverless, producer/consumer, MERGE on payment_id) | not started |
| 6 | dbt v2 project + Bronze (4 typed views) + tests | DONE 2026-11-19 (28/28 tests pass) |
| 7-9 | Silver (dedupe, SCD2, incremental) + Gold (PO receipts, 3-way match, exceptions) | Silver DONE 2026-11-26 (20 tests); Gold G1-G3 DONE 2026-11-30; G4 (unit tests, contract, warn severity) next |
| 10 | Airflow DAG (Docker) | not started |
| 11 | GitHub Actions CI/CD (dev/CI/prod databases) | not started |
| 12 | dbt docs, README with honest Status section | not started |

## Environment facts
- Machine: Mac (Apple silicon), zsh, VS Code terminal, Python 3.11 venv at `.venv`, project root `~/Desktop/finance pipeline`.
- Repo: github.com/NarendraSinghChilwal/finance-pipeline (branch main). Latest commit when written: 06be9cd.
- Terraform 1.15.x installed via `brew install hashicorp/tap/terraform`. State is LOCAL (gitignored). Saved plans (`tfplan`) are gitignored.
- AWS: region eu-west-1. Admin identity = IAM user `NarendraChilwal` (MFA), CLI profile `finance-pipeline`.
  Service identity = IAM user `finance-pipeline-loader` (S3 put/get/delete/list on ONE bucket only), keys in `.env` as LOADER_AWS_*.
- S3 bucket: `finance-pipeline-ingest-2026` (public access blocked, versioning on, SSE-S3). Layout: `<dataset>/<YYYY-MM-DD>/<dataset>_<runid>.csv`.
  Currently holds 8 objects: two runs (20260822T130416 and 20261116T141623), one file per batch dataset each.
  Phase 4 COPY INTO will load BOTH runs into RAW -- expected; the same business IDs appear once per run, so Silver must dedupe (or load one run only).
- AWS account is on a FREE PLAN with credits (ends ~21 Feb 2027). Check MSK Serverless is allowed before Phase 5.
- Snowflake: ENTERPRISE edition trial, AWS eu-west-1 (Ireland). Created 2026-11-16, 30-day trial (~$400 credits), ends ~2026-12-16.
  Account identifier: organization `VMYOYIJ`, account `EB08969`. Default session timezone is America/Los_Angeles (-0800) -- set explicitly later.
  Existing default warehouses (COMPUTE_WH, SNOWFLAKE_LEARNING_WH, SYSTEM$STREAMLIT_NOTEBOOK_*) all set to AUTO_SUSPEND=60. Leave them alone.
  Resource monitor `ACCOUNT_GUARD` (50 credits/month, notify 75%, suspend 90%, suspend now 100%) is set at ACCOUNT level.
  Created manually (needs ACCOUNTADMIN, which automation must not hold) -- document this in the README.
  Service user `TERRAFORM_SVC` (TYPE=SERVICE, key-pair only, no password) holds SYSADMIN + SECURITYADMIN.
  Private key `~/.snowflake/tf_key.p8` (never in repo/chat), public key `~/.snowflake/tf_key.pub`.
- Terraform files in `infra/`: providers.tf (ONE required_providers block: hashicorp/aws ~>5.0, snowflakedb/snowflake ~>2.0),
  snowflake.tf (two provider configs: default role SYSADMIN, alias `security_admin` role SECURITYADMIN), variables.tf, s3.tf, iam.tf,
  snowflake_objects.tf (SYSADMIN-owned objects), snowflake_rbac.tf (roles + grants via SECURITYADMIN). Terraform login as TERRAFORM_SVC PROVEN.
  snowflake_ingest.tf (Phase 4): IAM role finance-pipeline-snowflake-s3-read (read-only, trusts only the integration's IAM user + external ID),
  storage integration FINANCE_S3_INT (allowed location = the bucket only), 4 external stages RAW.<DATASET>_STAGE with inline CSV format
  (skip_header 1, quoted fields, null_if ['']), USAGE on stages to LOADER_ROLE only. ONE apply: the role ARN is built as a string, so the
  integration doesn't depend on the role resource (no cycle). snowflake_raw_tables.tf: RAW.SUPPLIERS / PURCHASE_ORDERS / RECEIPTS / INVOICES,
  all business columns VARCHAR + _SOURCE_FILE, _SOURCE_ROW_NUMBER, _LOADED_AT. snowflake_table is preview -> preview_features_enabled =
  ["snowflake_table_resource"] on the SYSADMIN provider only. Stage/integration resources used are the new stable ones (no preview flag).
- Bootstrap (ACCOUNTADMIN, by hand, recorded in sql/00_bootstrap_accountadmin.sql): GRANT CREATE INTEGRATION ON ACCOUNT TO ROLE SYSADMIN.
- RAW loaded 2026-11-16 by Narendra as LOADER_ROLE with sql/04_load_raw.sql: SUPPLIERS 467, PURCHASE_ORDERS 10000, RECEIPTS 6658,
  INVOICES 12360 -- each from 2 files (runs 20260822T130416 + 20261116T141623). Re-run = "0 files processed" (load metadata, 64 days).
  CORRECTED 2026-11-19 (data profiled): the two runs share NO ids (generator makes fresh UUIDs). Real duplicates are inside a run and
  intentional: invoices 12,360 rows / 12,000 distinct ids (re-submissions = anomaly), suppliers 467 / 400 (SCD2 versions).
  POs (10,000) and receipts (6,658) are unique. 483 invoices have no PO (anomaly). All links intact (receipt->PO, PO->supplier, invoice->PO).
- Service users (infra/snowflake_service_users.tf, TYPE=SERVICE, key-pair only, keys in ~/.snowflake/*_svc_rsa_key.p8):
  LOADER_SVC -> LOADER_ROLE / LOADING_WH; DBT_SVC -> TRANSFORMER_ROLE / TRANSFORMING_WH. Public key read by Terraform via file().
- dbt v2 (dbt==2.0.12 pinned; v1 beta uninstalled). Connection in ~/.dbt/profiles.yml (profile finance_pipeline, target dev, DBT_SVC,
  private_key_path, FINANCE_DEV, default schema BRONZE). `dbt debug` passes. Project in dbt/: dbt_project.yml (folder -> schema +
  materialization: bronze=view, silver/gold=table), macros/generate_schema_name.sql (use +schema exactly), models/bronze/_sources.yml
  (source 'raw' = FINANCE_DEV.RAW; TODO: use target.database when adding environments).
- Bronze (written by Narendra): bronze_invoices / _suppliers / _purchase_orders / _receipts = RAW typed with try_cast
  (money number(18,2), counts number(38,0), date, timestamp_tz, boolean) + lineage passthrough. Manual checks: counts = RAW, 0 bad casts.
- Tests: models/bronze/_bronze_models.yml (26 generic: not_null, unique on po_id/receipt_id only, accepted_values, relationships) +
  tests/assert_bronze_rowcounts_match_raw.sql (technical reconciliation) + tests/assert_due_date_not_before_invoice_date.sql
  (written by Narendra). NOT tested on purpose: unique invoice_id / supplier_id, not_null invoice po_id (real business events).
- Silver (written by Narendra, dbt/models/silver):
  silver_invoices = one row per invoice_id: first submission kept (ROW_NUMBER over invoice_id ORDER BY ingested_at, _source_row_number,
  QUALIFY = 1), submission_count = COUNT(*) OVER (PARTITION BY invoice_id). INCREMENTAL (unique_key invoice_id, MERGE): later runs reprocess
  ALL Bronze rows of invoice_ids touched by new loads (_loaded_at > max in {{ this }}), so first-kept + count stay correct on full history.
  12,000 rows. silver_suppliers = SCD2 derived with LEAD (no snapshot: the feed already contains history): valid_from = updated_at,
  valid_to = LEAD(updated_at), is_current = valid_to IS NULL. 467 rows, 400 current. Tests: _silver_models.yml + singular tests
  (invoice reconciliation SUM(submission_count) = Bronze rows; suppliers grain, valid dates, current flag, rowcount = Bronze). 20 pass.
  silver_purchase_orders/receipts deliberately NOT built: POs and receipts are already unique (Gold reads Bronze directly).
- Gold (dbt/models/gold, all tables):
  gold_po_receipts = one row per PO (ALL 10,000 POs, LEFT JOIN receipts aggregated per PO first: no fan-out). Undelivered POs kept with
  receipt_count = 0 / total_quantity_received = 0 (3,342 POs). Profiling: max 1 receipt per PO today, aggregated anyway (partial deliveries).
  gold_three_way_match = one row per invoice (12,000): FROM silver_invoices, LEFT to-one joins to POs, gold_po_receipts, supplier AS OF
  invoice date (half-open range on valid_from::date / valid_to::date) and current supplier. received_value = received qty x unit_price.
  invoice_before_supplier_setup (293 invoices dated 1-79 days before the supplier's first version; 9 same-day misses were a DATE vs
  TIMESTAMP bug, fixed with ::date). bank_changed_since_invoice (906).
  gold_invoice_exceptions = long format, one row per (invoice_id, exception_type), UNION ALL of 9 rules. Counts: BANK_CHANGED 906,
  QUANTITY_MISMATCH 832, CURRENCY_MISMATCH 707, AMOUNT_MISMATCH 507 (same currency only, tolerance = var amount_tolerance 1.00 in
  dbt_project.yml), NO_PO 470, CANCELLED_PO 386, DUPLICATE_SUBMISSION 360, INVOICE_BEFORE_SUPPLIER_SETUP 293, NOTHING_RECEIVED 0
  (every billed-undelivered invoice is on a CANCELLED PO; rule kept for real data -> prove it with a dbt unit test in G4).
  Overlap rule: root cause only where one problem causes another (cancelled -> nothing received; currency -> amount); independent ones overlap.
  Tests: grain/unique/not_null/accepted_values/relationships + reconciliations (qty Gold = Bronze, 3-way rowcount = Silver). All pass.
- Reconciliation tests use IS DISTINCT FROM (not !=) so a NULL SUM on an empty table cannot silently pass.
- Interview doc: claude.ai Project file claude/interview-question-bank.md (Part A coding cheat sheet, Part B questions, updated 2026-11-30).
- SQL lives in sql/ (versioned); Snowsight worksheets are only where it is run.
- Phase 2 objects (all Terraform): warehouses LOADING_WH / TRANSFORMING_WH / REPORTING_WH (XSMALL, auto_suspend 60, auto_resume,
  initially suspended, statement timeout 1800s); database FINANCE_DEV (var `snowflake_database_name`, retention 1 day, PUBLIC dropped);
  schemas RAW, BRONZE, SILVER, GOLD (all MANAGED ACCESS -- dbt owns its tables but cannot grant on them; access is decided only in Terraform).
  Roles (all granted to SYSADMIN so no orphaned objects): LOADER_ROLE (LOADING_WH; USAGE RAW; INSERT+SELECT on all+future RAW tables),
  TRANSFORMER_ROLE (TRANSFORMING_WH; SELECT all+future RAW tables; USAGE+CREATE TABLE+CREATE VIEW on BRONZE/SILVER/GOLD),
  REPORTER_ROLE (REPORTING_WH; SELECT all+future tables and views in GOLD only). Object grants are schema-level, ALL + FUTURE pairs.
  Verified: CREATE TABLE in GOLD as REPORTER_ROLE fails with insufficient privileges (negative test).
- `.env` variable names: SNOWFLAKE_ACCOUNT/USER/PASSWORD (blank, unused -- Snowflake access is key-pair), AWS_PROFILE,
  LOADER_AWS_ACCESS_KEY_ID, LOADER_AWS_SECRET_ACCESS_KEY, LOADER_AWS_REGION, S3_LANDING_BUCKET.

## Data contract (raw files exactly as generated -- no anomaly labels, Gold must detect them)
- suppliers.csv: supplier_id,supplier_name,contact_email,country,currency,payment_terms,bank_account,is_active,created_at,updated_at
  (~15% of suppliers appear twice with changed payment_terms/bank_account and later updated_at = SCD2 source; is_active written as True/False)
- purchase_orders.csv: po_id,supplier_id,quantity,unit_price,line_total,currency,po_date,expected_delivery_date,status,ingested_at
  (status OPEN/CLOSED/CANCELLED)
- receipts.csv: receipt_id,po_id,supplier_id,quantity_received,receipt_date,received_by,ingested_at
- invoices.csv: invoice_id,supplier_id,po_id,invoice_amount,po_currency,invoice_currency,invoice_date,due_date,status,ingested_at
  (po_id and po_currency are EMPTY STRINGS when missing -- COPY INTO needs EMPTY_FIELD_AS_NULL / NULL_IF handling; ~3% re-submitted duplicate rows)
- payments.jsonl (local only until Phase 5): payment_id,invoice_id,supplier_id,amount_paid,invoice_amount,currency,payment_date,
  payment_method,tranche,event_timestamp,updated_at (partial payments = 2 events, tranche 1 and 2, same invoice_id)
- Timestamps are ISO-8601 with timezone (e.g. 2026-08-22T13:04:16+00:00); dates are YYYY-MM-DD.
- Anomalies injected (all unlabelled): receipt qty != PO qty, invoice amount != PO line_total, invoice currency != PO currency,
  invoice with no PO, invoice against a CANCELLED PO, duplicate invoice submissions, late payments, partial payments, supplier SCD2 changes.
- Generator: `python scripts/generate_raw_data.py [--local-only] [--seed N] [--num-pos N ...]`. Tests: `pytest` (24 pass).

## Key design decisions (with the "why" -- be ready to explain in interviews)
- One S3 bucket, dataset-first prefixes: one prefix = one stage = one scoped IAM policy; fewer policy surfaces to keep in sync.
- Separate admin and service identities in AWS and Snowflake: blast-radius limitation (same principle as the resource monitor).
- Raw data carries no anomaly flags; detection happens in Gold. Bronze is thin/raw, Silver cleans/dedupes/MERGEs, Gold holds business logic.
- Payments MERGE key = payment_id with updated_at comparison (upsert), because Kafka is at-least-once.
- dbt test severity rule: `error` for anything that would make finance distrust the reconciliation; `warn` for cosmetic issues.
- Airflow: retries (about 2, with backoff) for transient task failures; consumer health check should alert fast with ~0 retries.
- Snowflake dev/CI/prod = separate DATABASES in one account (FINANCE_DEV now; FINANCE_CI and FINANCE_PROD in Phase 11).
- Terraform splits provider roles: SYSADMIN creates objects, SECURITYADMIN creates roles/grants. ACCOUNTADMIN is never held by automation.

## Next steps (in order)
1. Gold G4: dbt unit tests for the exception rules (esp. NOTHING_RECEIVED, which real data never triggers), model contract on
   gold_invoice_exceptions, warn-severity test on exception counts. Narendra writes docs/data_dictionary.md (grain, key, nullable
   columns, links per table). Optional: docs/source_to_target_mapping.md.
2. Decide before the Snowflake trial ends (~2026-12-16): finish within the window, add a card (pay-as-you-go), or rebuild in a new
   trial with Terraform (proves reproducibility).
3. Phase 5 (MSK Serverless): create per session and DELETE (not stop) at the end -- no auto-suspend. IAM auth only.
   Consumer test "same payment delivered twice -> one row". Add UPDATE to LOADER_ROLE's RAW grants for the MERGE. Then Gold part 2
   (late + partial payment anomalies).
4. Later: masking policy on suppliers.bank_account for REPORTER_ROLE; source database via target.database; TIMEZONE='UTC' on service users.

## Open items
- Check the Snowflake activation email was clicked.
- Snowflake trial ends ~2026-12-16. Remaining (approx. sessions): Gold G4 1, Kafka + Gold part 2 2-3, Airflow 2, CI/CD + docs 1-2.
- dbt 2.0.13 is available: do NOT upgrade mid-project (pinned 2.0.12); upgrade later as a separate, tested change.
- _loaded_at shows -0800 (account default timezone) while ingested_at is UTC: set TIMEZONE='UTC' on service users (Terraform).
- Stray file `Good.docx` in the project root (gitignored, harmless).
- Remote Terraform state, second environment, encrypted key in a secrets manager = "what I'd change for production" (README Status section).

## Lessons / interview stories (real things that happened)
- A saved Terraform plan (`tfplan`) got committed; checked it for secrets (none), untracked it, gitignored plan files and keys.
- Rotated the loader AWS key with `terraform apply -replace=...` (2026-11-16). Old key was destroyed before .env had the new one = brief outage;
  production fix is zero-downtime rotation (second key -> deploy -> delete old) or no long-lived keys at all (IAM role). Wrote the new key into
  .env straight from `terraform output` with sed (no clipboard), verified by a real S3 upload.
- A stray `%` (zsh end-of-output marker) copied into a secret key caused AWS SignatureDoesNotMatch. Use `| pbcopy` instead of hand-copying.
- A second `required_providers` block in another file made `terraform init` fail; Terraform allows exactly one per module.
- Seeding the generator exposed two reproducibility traps: uuid4 is not seedable, and iterating a set of strings varies with PYTHONHASHSEED.
- The old Snowflake provider (`snowflake-labs`, 0.x) is outdated; current is `snowflakedb/snowflake` 2.x.
- Copied grant syntax from the Pulumi docs (`on_schema = { ... }`) -> `terraform validate` failed: in HCL those are nested BLOCKS
  (`on_schema { ... }`), not map attributes. Validate before trusting any snippet.
- Negative RBAC test: CREATE TABLE as REPORTER_ROLE fails as designed. Did NOT click Snowsight's "Resolve access error" (it would grant the privilege).

- Pulumi docs mirror the provider version but NOT HCL names: describe_outputs -> describe_output, null_ifs -> null_if. Validate catches it.
- First COPY INTO written by Narendra himself: caught stage-name typo, missing ';', SUUPLIERS typo and $1-$10 on the 7-column receipts file
  (column-count mismatch). DESC TABLE before writing a load is the habit. Idempotency shown live (0 files processed on re-run).
- COPY idempotency is FILE-level (path + checksum, per table, 64 days): changed content or a renamed copy WILL reload. Row-level
  idempotency is a modelling job (Silver dedupe; MERGE on payment_id for streaming).

- dbt v2 surfaced on install (newer than Claude's training); chose v2 as vendor default for new projects, pinned 2.0.12.
- Saving a dbt model changes nothing in Snowflake until `dbt run`; a moved file shows as a strikethrough tab in VS Code (saving recreates it).
- Profiling before testing: rows vs distinct ids showed which `unique` tests would be noise. "A test encodes what must ALWAYS be true at that layer."
- Silver dedupe: duplicates were exact copies with tied ingested_at; only _source_row_number (position in file, not a time) differed ->
  tiebreaker needed for a deterministic winner. Broke the model on purpose (= 2): unique still passed, only reconciliation failed.
- Incremental + dedupe trap: a window only sees the filtered batch and MERGE blindly overwrites -> filter by affected KEYS, reprocess full history.
- `git add dbt/models/silver` committed a broken draft (silver_purchase_orders.sql); removed with git rm. Read git status before git add.
- Reconciliation with != passes silently when a SUM is NULL (empty table): switched all to IS DISTINCT FROM.
- 3-way match check found 302 invoices with no supplier version: profiled -> 9 were a DATE vs TIMESTAMP bug (fixed), 293 genuinely
  predate supplier setup (turned into a named flag). Predicted the new counts before rerunning (302 -> 293, 1,207 -> 906).
- A rule returning 0 rows (NOTHING_RECEIVED) is profiled before accepting it: all 386 billed-undelivered invoices were on CANCELLED POs.
- Recurring slips to watch: YAML indentation (column number in the error = wrong indent on that line), missing ';', unsaved files (●),
  running dbt outside dbt/, pasting a test into a model file (self-reference).

## How to work with me (Narendra)
- I want exact commands and copy-paste code and clear "do this next" steps, not a stream of questions. I am short on patience for long setup.
- Explain concepts as: simple analogy -> why it matters in production -> practical takeaway. I am preparing for DE interviews and want
  lead-level reasoning, plus "how would I say this in an interview".
- Tell me where to run things (VS Code terminal vs Snowflake worksheet vs AWS console). Never ask me to paste secrets; I redact keys in screenshots.
- Flag scope creep (PySpark, Hadoop, Scala) before helping with it. Be honest about what is simplified versus production-grade.
- Run git write commands from my terminal, not from a sandbox (stale lock files). Commit with explicit `git add <paths>`, never `git add .`.

## Routine loops
- Save work: `git status` -> `git add <files>` -> `git commit -m` -> `git push origin main`
- Check code: `pip install -r requirements-dev.txt` -> `pytest`
- Change infra: `terraform init` -> `terraform plan` -> `terraform apply`  (run from `infra/`)
