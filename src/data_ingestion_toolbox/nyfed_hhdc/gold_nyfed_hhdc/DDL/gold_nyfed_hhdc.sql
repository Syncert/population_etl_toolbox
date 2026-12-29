-- Publication views over household debt from the New York Fed's Household
-- Debt and Credit workbooks (household-debt). Applied by the bootstrap
-- manifest in the `gold` phase and re-applied by the DAG's
-- `ensure_nyfed_hhdc_schema` task; this file is the only definition of these
-- views.

CREATE SCHEMA IF NOT EXISTS gold_nyfed_hhdc;

-- The published measures. Kept equal to nyfed_hhdc/measures.py by a unit test.
-- `file_scope` names the workbook a measure is read from: `report` (the nation,
-- every quarter) or `state` (every state and the nation, fourth quarters).
CREATE OR REPLACE VIEW gold_nyfed_hhdc.measure_definition AS
SELECT measure.metric_key::TEXT AS metric_key,
       measure.metric_key::TEXT AS measure_id,
       measure.file_scope::TEXT AS file_scope,
       measure.label::TEXT AS measure_label,
       measure.unit::TEXT AS unit,
       measure.source_table::TEXT AS source_table,
       measure.source_column::TEXT AS source_column,
       (measure.basis || ' '
           || CASE measure.file_scope
                  WHEN 'report' THEN 'From the workbook of the Quarterly Report on Household Debt '
                      || 'and Credit, which restates every quarter from 2003 each time.'
                  ELSE 'From the State Level Household Debt Statistics workbook, which the '
                      || 'New York Fed says need not match the quarterly report: it leaves out '
                      || 'the territories and other areas and has sampling variation of its own.'
              END
           || ' Source: New York Fed Consumer Credit Panel / Equifax.')::TEXT AS observation_basis
FROM (VALUES
    ('balance_mortgage', 'report', 'Household debt balance: mortgages', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'Mortgage',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_heloc', 'report', 'Household debt balance: home equity lines of credit', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'HE Revolving',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_auto', 'report', 'Household debt balance: auto loans', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'Auto Loan',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_credit_card', 'report', 'Household debt balance: credit cards', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'Credit Card',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_student_loan', 'report', 'Household debt balance: student loans', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'Student Loan',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_other', 'report', 'Household debt balance: other household debt', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'Other',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_total', 'report', 'Household debt balance: all debt', 'trillions of dollars',
     'Total Debt Balance and Its Composition', 'Total',
     'What households owe at the end of the quarter, in trillions of dollars of that quarter. Other is the New York Fed''s own category for the rest of household debt.'),
    ('balance_share_current', 'report', 'Share of household debt that is current', 'percent',
     'Total Balance by Delinquency Status', 'Current',
     'The part of all household debt in each stage of delinquency at the end of the quarter, in the New York Fed''s own stages.'),
    ('balance_share_30_days_late', 'report', 'Share of household debt 30 days late', 'percent',
     'Total Balance by Delinquency Status', '30 days late',
     'The part of all household debt in each stage of delinquency at the end of the quarter, in the New York Fed''s own stages.'),
    ('balance_share_60_days_late', 'report', 'Share of household debt 60 days late', 'percent',
     'Total Balance by Delinquency Status', '60 days late',
     'The part of all household debt in each stage of delinquency at the end of the quarter, in the New York Fed''s own stages.'),
    ('balance_share_90_days_late', 'report', 'Share of household debt 90 days late', 'percent',
     'Total Balance by Delinquency Status', '90 days late',
     'The part of all household debt in each stage of delinquency at the end of the quarter, in the New York Fed''s own stages.'),
    ('balance_share_120_plus_days_late', 'report', 'Share of household debt 120 or more days late', 'percent',
     'Total Balance by Delinquency Status', '120+ days late',
     'The part of all household debt in each stage of delinquency at the end of the quarter, in the New York Fed''s own stages.'),
    ('balance_share_severely_derogatory', 'report', 'Share of household debt severely derogatory', 'percent',
     'Total Balance by Delinquency Status', 'Severely Derogatory',
     'The part of all household debt in each stage of delinquency at the end of the quarter, in the New York Fed''s own stages.'),
    ('pct_balance_90plus_mortgage', 'report', 'Share of balance 90 or more days late: mortgages', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'MORTGAGE',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_90plus_heloc', 'report', 'Share of balance 90 or more days late: home equity lines of credit', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'HELOC',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_90plus_auto', 'report', 'Share of balance 90 or more days late: auto loans', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'AUTO',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_90plus_credit_card', 'report', 'Share of balance 90 or more days late: credit cards', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'CC',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_90plus_student_loan', 'report', 'Share of balance 90 or more days late: student loans', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'STUDENT LOAN',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_90plus_other', 'report', 'Share of balance 90 or more days late: other household debt', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'OTHER',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_90plus_all', 'report', 'Share of balance 90 or more days late: all debt', 'percent',
     'Percent of Balance 90+ Days Delinquent by Loan Type', 'ALL',
     'The part of each kind of debt that is 90 or more days late at the end of the quarter.'),
    ('pct_balance_new_30plus_mortgage', 'report', 'Share of balance newly 30 or more days late: mortgages', 'percent',
     'New Delinquent* Balances by Loan Type', 'MORTGAGE',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_30plus_heloc', 'report', 'Share of balance newly 30 or more days late: home equity lines of credit', 'percent',
     'New Delinquent* Balances by Loan Type', 'HELOC',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_30plus_auto', 'report', 'Share of balance newly 30 or more days late: auto loans', 'percent',
     'New Delinquent* Balances by Loan Type', 'AUTO',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_30plus_credit_card', 'report', 'Share of balance newly 30 or more days late: credit cards', 'percent',
     'New Delinquent* Balances by Loan Type', 'CC',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_30plus_student_loan', 'report', 'Share of balance newly 30 or more days late: student loans', 'percent',
     'New Delinquent* Balances by Loan Type', 'STUDENT LOAN',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_30plus_other', 'report', 'Share of balance newly 30 or more days late: other household debt', 'percent',
     'New Delinquent* Balances by Loan Type', 'OTHER',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_30plus_all', 'report', 'Share of balance newly 30 or more days late: all debt', 'percent',
     'New Delinquent* Balances by Loan Type', 'Total',
     'The part of each kind of debt that became 30 or more days late during the quarter (the report''s flow into early delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_mortgage', 'report', 'Share of balance newly 90 or more days late: mortgages', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'MORTGAGE',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_heloc', 'report', 'Share of balance newly 90 or more days late: home equity lines of credit', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'HELOC',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_auto', 'report', 'Share of balance newly 90 or more days late: auto loans', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'AUTO',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_credit_card', 'report', 'Share of balance newly 90 or more days late: credit cards', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'CC',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_student_loan', 'report', 'Share of balance newly 90 or more days late: student loans', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'STUDENT LOAN',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_other', 'report', 'Share of balance newly 90 or more days late: other household debt', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'OTHER',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('pct_balance_new_90plus_all', 'report', 'Share of balance newly 90 or more days late: all debt', 'percent',
     'New Seriously Delinquent* Balances by Loan Type', 'ALL',
     'The part of each kind of debt that became 90 or more days late during the quarter (the report''s flow into serious delinquency), as the New York Fed states it.'),
    ('consumers_with_credit_report', 'state', 'Consumers with a credit report', 'consumers',
     'population', '',
     'People aged 18 or older with an Equifax credit report at the end of the fourth quarter, estimated from the New York Fed''s 5 percent sample.'),
    ('per_capita_auto', 'state', 'Auto loan debt per consumer', 'dollars per consumer with a credit report',
     'auto', '',
     'The average balance per consumer with an Equifax credit report, aged 18 or older, at the end of the fourth quarter, in dollars of that year. Consumers without a credit report are not counted, so this is not per resident.'),
    ('per_capita_credit_card', 'state', 'Credit card debt per consumer', 'dollars per consumer with a credit report',
     'creditcard', '',
     'The average balance per consumer with an Equifax credit report, aged 18 or older, at the end of the fourth quarter, in dollars of that year. Consumers without a credit report are not counted, so this is not per resident.'),
    ('per_capita_mortgage', 'state', 'Mortgage debt per consumer', 'dollars per consumer with a credit report',
     'mortgage', '',
     'The average balance per consumer with an Equifax credit report, aged 18 or older, at the end of the fourth quarter, in dollars of that year. Consumers without a credit report are not counted, so this is not per resident. Home equity lines of credit are not included.'),
    ('per_capita_student_loan', 'state', 'Student loan debt per consumer', 'dollars per consumer with a credit report',
     'studentloan', '',
     'The average balance per consumer with an Equifax credit report, aged 18 or older, at the end of the fourth quarter, in dollars of that year. Consumers without a credit report are not counted, so this is not per resident. Drawn from a 1 percent sample.'),
    ('per_capita_total', 'state', 'All household debt per consumer', 'dollars per consumer with a credit report',
     'total', '',
     'The average balance per consumer with an Equifax credit report, aged 18 or older, at the end of the fourth quarter, in dollars of that year. Consumers without a credit report are not counted, so this is not per resident.'),
    ('state_pct_balance_90plus_auto', 'state', 'Share of auto loan debt 90 or more days late', 'percent',
     'auto_delinq', '',
     'The part of the balance 90 or more days late at the end of the fourth quarter.'),
    ('state_pct_balance_90plus_credit_card', 'state', 'Share of credit card debt 90 or more days late', 'percent',
     'creditcard_delinq', '',
     'The part of the balance 90 or more days late at the end of the fourth quarter.'),
    ('state_pct_balance_90plus_mortgage', 'state', 'Share of mortgage debt 90 or more days late', 'percent',
     'mortgage_delinq', '',
     'The part of the balance 90 or more days late at the end of the fourth quarter.'),
    ('state_pct_balance_90plus_student_loan', 'state', 'Share of student loan debt 90 or more days late or in default', 'percent',
     'studentloan_delinq', '',
     'The part of the balance 90 or more days late at the end of the fourth quarter. Includes loans in default. Drawn from a 1 percent sample.')

) AS measure(metric_key, file_scope, label, unit, source_table, source_column, basis);

-- Every published capture of every figure: a newer report or a replaced state
-- workbook is a second row with its own capture and retrieval time, never an
-- overwrite. `attribution` is the source line and copyright notice the New
-- York Fed's terms require on every copy
-- (https://www.newyorkfed.org/privacy/termsofuse). The predicate states the
-- served geography rule (DB-035).
CREATE OR REPLACE VIEW gold_nyfed_hhdc.observation_revision AS
SELECT fact.metric_key,
       measure.measure_id,
       measure.measure_label,
       measure.unit,
       measure.file_scope,
       measure.observation_basis,
       fact.period_year AS year,
       fact.period_quarter AS quarter,
       MAKE_DATE(fact.period_year, 3 * fact.period_quarter - 2, 1) AS period_start,
       (MAKE_DATE(fact.period_year, 3 * fact.period_quarter - 2, 1)
           + INTERVAL '3 months' - INTERVAL '1 day')::DATE AS period_end,
       fact.geo_id,
       fact.geo_sk,
       fact.geo_type,
       gold_glossary.geo_grain(fact.geo_type) AS geo_level,
       fact.value_source,
       fact.value,
       fact.value_status,
       fact.missing_reason,
       file.release_label,
       file.edition,
       ('Source: New York Fed Consumer Credit Panel / Equifax. © ' || file.edition_year
           || ' Federal Reserve Bank of New York. Content from the New York Fed subject to '
           || 'the Terms of Use at newyorkfed.org.')::TEXT AS attribution,
       file.published_at,
       fact.retrieved_at,
       TO_CHAR(fact.retrieved_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS release_key,
       (fact.period_year || 'Q' || fact.period_quarter || '|' || fact.geo_id || '|'
           || fact.metric_key)::TEXT AS source_record_id,
       fact.capture_id,
       fact.run_id
FROM silver_nyfed_hhdc.fact_figure AS fact
JOIN control.nyfed_hhdc_file AS file ON file.run_id = fact.run_id
JOIN gold_nyfed_hhdc.measure_definition AS measure ON measure.metric_key = fact.metric_key
WHERE file.status = 'published'
  AND fact.geography_status NOT IN ('unmapped', 'unsupported', 'ambiguous');

-- One figure per measure, place and quarter: the newest published capture.
CREATE OR REPLACE VIEW gold_nyfed_hhdc.observation_latest AS
SELECT DISTINCT ON (revision.metric_key, revision.geo_id, revision.year, revision.quarter)
       revision.*
FROM gold_nyfed_hhdc.observation_revision AS revision
ORDER BY revision.metric_key, revision.geo_id, revision.year, revision.quarter,
         revision.retrieved_at DESC, revision.capture_id DESC;

CREATE OR REPLACE VIEW gold_nyfed_hhdc.measure_export AS
SELECT metric_key AS source_object_key, metric_key, measure_id,
       measure_label, unit, observation_basis, file_scope, source_table, source_column,
       'nyfed_hhdc:v1'::TEXT AS schema_version
FROM gold_nyfed_hhdc.measure_definition;

COMMENT ON SCHEMA gold_nyfed_hhdc IS
    'Policy-free publication views for household debt (New York Fed Consumer Credit Panel / Equifax).';

COMMENT ON VIEW gold_nyfed_hhdc.observation_latest IS
    'One household debt figure per measure, place and quarter: the newest published capture. '
    'Every copy must carry the attribution column (New York Fed terms of use).';
