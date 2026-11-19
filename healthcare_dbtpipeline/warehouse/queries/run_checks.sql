-- =============================================================================
-- run_checks.sql -- what did the last pipeline run add or change?
--
-- Run in pgAdmin against database `healthcare` AFTER the DAG's dbt_core task
-- finishes. Every query looks at the MOST RECENT run on its own, so nothing
-- needs editing between runs.
--
-- How "this run" is identified: every dim/fact row carries dbt_updated_at,
-- the start time of the dbt run that last wrote it, and etl_control.last_run_at
-- holds each model's most recent run time. Rows where the two match were
-- written by the last run.
--
-- dim_member (rebuilt 2026-11-18): each run DELETES and REBUILDS every version
-- of each member in the batch, from that member's full history. So for
-- dim_member, "written by the last run" = ALL versions of the members the
-- batch touched, changed or not. What actually changed is read from each
-- version's src_load_id (the newest load that contributed to it). Versions
-- are DATE-grain with an INCLUSIVE valid_to (the next version starts
-- valid_to + 1); valid_to NULL = current. member_key '-1' (member_id
-- 'UNKNOWN') is the Unknown member that unresolved facts point at; it is
-- rewritten every run, so the dim_member sections leave it out.
--
-- Sections
--   0. Did dbt_core actually run?           6. Fact rows written this run
--   1. Raw: loads and what the last one     7. Unresolved keys this run
--      landed                               8. dim_member timeline sanity check
--   2. Summary: rows written per model      9. Versions / before-after
--   3. dim_member: members the run touched 10. Duplicate records scenario
--   4. dim_member: their versions          11. Invalid status code scenario
--   5. New members end to end              12. Late-arriving record scenario
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 0. Did dbt_core actually run?
-- last_run_at should be the time of your DAG run. If it is older, dbt_core did
-- not run (e.g. test_staging failed) and everything below shows the PREVIOUS
-- run. last_load_id should equal the newest committed load in section 1.
-- -----------------------------------------------------------------------------
select model_name,
       last_load_id,
       to_timestamp(split_part(last_load_id, '.', 1)::numeric) as load_time,
       last_run_at,
       rows_processed
from dbt_ssitoula.etl_control
order by model_name;


-- -----------------------------------------------------------------------------
-- 1a. Raw: the last few loads (status 0 = committed)
-- -----------------------------------------------------------------------------
select load_id,
       to_timestamp(split_part(load_id, '.', 1)::numeric) as loaded_at,
       status
from raw._dlt_loads
order by load_id desc
limit 10;


-- -----------------------------------------------------------------------------
-- 1b. Raw: rows the latest load landed, per table, with the business keys
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select 'members' as raw_table, count(*) as rows,
       left(string_agg(member_id, ', ' order by member_id), 300) as ids
from raw.members, l where _dlt_load_id = l.lid
union all
select 'enrollment', count(*), left(string_agg(enrollment_id, ', ' order by enrollment_id), 300)
from raw.enrollment, l where _dlt_load_id = l.lid
union all
select 'premium_billing', count(*), left(string_agg(billing_id, ', ' order by billing_id), 300)
from raw.premium_billing, l where _dlt_load_id = l.lid
union all
select 'pcp_assignment', count(*), left(string_agg(assignment_id, ', ' order by assignment_id), 300)
from raw.pcp_assignment, l where _dlt_load_id = l.lid
union all
select 'groups', count(*), left(string_agg(group_id, ', ' order by group_id), 300)
from raw.groups, l where _dlt_load_id = l.lid
union all
select 'plans', count(*), left(string_agg(plan_id, ', ' order by plan_id), 300)
from raw.plans, l where _dlt_load_id = l.lid
union all
select 'pcp_reference', count(*), left(string_agg(pcp_id, ', ' order by pcp_id), 300)
from raw.pcp_reference, l where _dlt_load_id = l.lid;


-- -----------------------------------------------------------------------------
-- 2. Summary: rows the last run wrote, per model
-- For dims this counts new rows + rows closed/updated in place; for facts it
-- counts inserted + rewritten rows (sections 3 and 6 split those apart).
-- -----------------------------------------------------------------------------
with r as (select model_name, last_run_at as ts from dbt_ssitoula.etl_control)
select 'dim_member' as model, count(*) as rows_written_last_run
from dbt_ssitoula.dim_member t join r on r.model_name = 'dim_member' and t.dbt_updated_at = r.ts
union all
select 'dim_group', count(*)
from dbt_ssitoula.dim_group t join r on r.model_name = 'dim_group' and t.dbt_updated_at = r.ts
union all
select 'dim_plan', count(*)
from dbt_ssitoula.dim_plan t join r on r.model_name = 'dim_plan' and t.dbt_updated_at = r.ts
union all
select 'dim_provider', count(*)
from dbt_ssitoula.dim_provider t join r on r.model_name = 'dim_provider' and t.dbt_updated_at = r.ts
union all
select 'fact_enrollment', count(*)
from dbt_ssitoula.fact_enrollment t join r on r.model_name = 'fact_enrollment' and t.dbt_updated_at = r.ts
union all
select 'fact_billing', count(*)
from dbt_ssitoula.fact_billing t join r on r.model_name = 'fact_billing' and t.dbt_updated_at = r.ts
union all
select 'fact_pcp_assignment', count(*)
from dbt_ssitoula.fact_pcp_assignment t join r on r.model_name = 'fact_pcp_assignment' and t.dbt_updated_at = r.ts;


-- -----------------------------------------------------------------------------
-- 3. dim_member: the members the last run touched, and what kind of change
--   new member    -> the member has no raw rows before the newest load
--   late arrival  -> the newest load delivered a version dated BEFORE a version
--                    that was already loaded (out-of-order change), or dated
--                    more than 1 day before it was loaded (backdated)
--   change        -> anything else the newest load delivered (SCD2 or SCD1)
--   untouched-version rows of these members are rewritten too but unchanged
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts, last_load_id as lid
           from dbt_ssitoula.etl_control where model_name = 'dim_member'),
v as (
    select d.*,
           lead(d.src_load_id) over (partition by d.member_id order by d.valid_from) as next_version_load,
           to_timestamp(split_part(d.src_load_id, '.', 1)::numeric)::date              as loaded_on
    from dbt_ssitoula.dim_member d, r
    where d.member_id in (select member_id from dbt_ssitoula.dim_member, r
                          where dbt_updated_at = r.ts
                            and member_key <> '-1')      -- the Unknown row is rewritten every run
),
per_member as (
    select v.member_id,
           count(*)                                              as versions,
           count(*) filter (where v.src_load_id = r.lid)         as versions_from_newest_load,
           bool_or(v.src_load_id = r.lid
                   and (v.src_load_id > v.next_version_load
                        or (v.valid_from > date '1900-01-01' and v.loaded_on - v.valid_from > 1)))
                                                                 as has_late_arrival,
           not exists (select 1 from raw.members x
                       where x.member_id = v.member_id and x._dlt_load_id < r.lid) as is_new_member
    from v, r
    group by v.member_id, r.lid
)
select case when is_new_member            then '1 new member'
            when has_late_arrival         then '2 late arrival'
            when versions_from_newest_load > 0 then '3 change'
            else '4 rewritten, nothing new' end as change,
       count(*)      as members,
       sum(versions) as versions
from per_member
group by 1
order by 1;


-- -----------------------------------------------------------------------------
-- 4. dim_member: every version of the members the last run touched
-- from_newest_load = true marks versions the newest load delivered or changed.
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts, last_load_id as lid
           from dbt_ssitoula.etl_control where model_name = 'dim_member')
select d.member_id,
       row_number() over (partition by d.member_id order by d.valid_from) as version,
       d.first_name, d.last_name, d.address_line1, d.city, d.state, d.zip_code,
       d.valid_from, d.valid_to,
       d.src_load_id = r.lid                                              as from_newest_load,
       to_timestamp(split_part(d.src_load_id, '.', 1)::numeric)           as loaded_at,
       d.member_key
from dbt_ssitoula.dim_member d, r
where d.dbt_updated_at = r.ts
  and d.member_key <> '-1'           -- the Unknown row is rewritten every run
order by d.member_id, d.valid_from;


-- -----------------------------------------------------------------------------
-- 5. New members end to end (best view for the new_rows scenario)
-- One row per new member's enrollment, with how many billing / PCP rows link
-- to that member and whether the plan/group keys resolved. Expect each
-- new_rows member to show 1 version (valid_from 1900-01-01), 1 enrollment,
-- 3 billing rows, 1 PCP row. A 0 here with rows in section 6 means the
-- fact's member_key did not resolve (see section 7).
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts, last_load_id as lid
           from dbt_ssitoula.etl_control where model_name = 'dim_member'),
new_m as (
    select d.*
    from dbt_ssitoula.dim_member d, r
    where d.dbt_updated_at = r.ts
      and d.member_key <> '-1'       -- the Unknown row is rewritten every run
      and not exists (select 1 from raw.members x
                      where x.member_id = d.member_id and x._dlt_load_id < r.lid)
)
select m.member_id, m.first_name, m.last_name, m.state, m.valid_from,
       e.enrollment_id, e.coverage_type, e.effective_date,
       e.plan_key  is not null as plan_resolved,
       e.group_key is not null as group_resolved,
       (select count(*) from dbt_ssitoula.fact_billing b        where b.member_key = m.member_key) as billing_rows,
       (select count(*) from dbt_ssitoula.fact_pcp_assignment p where p.member_key = m.member_key) as pcp_rows
from new_m m
left join dbt_ssitoula.fact_enrollment e on e.member_key = m.member_key
order by m.member_id;


-- -----------------------------------------------------------------------------
-- 6a. Facts: new vs updated rows written by the last run
-- "updated" = the business id already existed in an earlier raw load.
-- (After a mode=replace load everything reads as "new": replace clears the
-- earlier raw loads, so there is nothing older to compare against.)
-- -----------------------------------------------------------------------------
with r as (select model_name, last_run_at as ts from dbt_ssitoula.etl_control)
select 'fact_enrollment' as model,
       case when exists (select 1 from raw.enrollment x
                         where x.enrollment_id = f.enrollment_id and x._dlt_load_id < f.src_load_id)
            then 'updated' else 'new' end as change,
       count(*) as rows
from dbt_ssitoula.fact_enrollment f
join r on r.model_name = 'fact_enrollment' and f.dbt_updated_at = r.ts
group by 1, 2
union all
select 'fact_billing',
       case when exists (select 1 from raw.premium_billing x
                         where x.billing_id = f.billing_id and x._dlt_load_id < f.src_load_id)
            then 'updated' else 'new' end,
       count(*)
from dbt_ssitoula.fact_billing f
join r on r.model_name = 'fact_billing' and f.dbt_updated_at = r.ts
group by 1, 2
union all
select 'fact_pcp_assignment',
       case when exists (select 1 from raw.pcp_assignment x
                         where x.assignment_id = f.assignment_id and x._dlt_load_id < f.src_load_id)
            then 'updated' else 'new' end,
       count(*)
from dbt_ssitoula.fact_pcp_assignment f
join r on r.model_name = 'fact_pcp_assignment' and f.dbt_updated_at = r.ts
group by 1, 2
order by 1, 2;


-- -----------------------------------------------------------------------------
-- 6b. fact_enrollment rows written by the last run
-- Facts store member_key, not member_id; the dim join brings member_id back.
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts from dbt_ssitoula.etl_control where model_name = 'fact_enrollment')
select f.enrollment_id, m.member_id, f.member_key, f.plan_key, f.group_key,
       f.coverage_type, f.effective_date, f.termination_date, f.transaction_date, f.src_load_id
from dbt_ssitoula.fact_enrollment f
join r on f.dbt_updated_at = r.ts
left join dbt_ssitoula.dim_member m on m.member_key = f.member_key
order by f.enrollment_id;


-- -----------------------------------------------------------------------------
-- 6c. fact_billing rows written by the last run
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts from dbt_ssitoula.etl_control where model_name = 'fact_billing')
select f.billing_id, m.member_id, f.member_key, f.enrollment_id,
       f.billing_period_start, f.billing_period_end, f.premium_amount,
       f.payment_status, f.payment_date, f.src_load_id
from dbt_ssitoula.fact_billing f
join r on f.dbt_updated_at = r.ts
left join dbt_ssitoula.dim_member m on m.member_key = f.member_key
order by f.billing_id;


-- -----------------------------------------------------------------------------
-- 6d. fact_pcp_assignment rows written by the last run
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts from dbt_ssitoula.etl_control where model_name = 'fact_pcp_assignment')
select f.assignment_id, m.member_id, f.member_key, f.provider_key, f.enrollment_id,
       f.is_active, f.effective_date, f.termination_date, f.src_load_id
from dbt_ssitoula.fact_pcp_assignment f
join r on f.dbt_updated_at = r.ts
left join dbt_ssitoula.dim_member m on m.member_key = f.member_key
order by f.assignment_id;


-- -----------------------------------------------------------------------------
-- 7. Unresolved keys among the rows the last run wrote
-- Non-zero = the point-in-time join found no dimension version covering the
-- fact's date (orphan id, or the fact dated before the dim version starts).
-- -----------------------------------------------------------------------------
with r as (select model_name, last_run_at as ts from dbt_ssitoula.etl_control)
select 'fact_enrollment' as model, count(*) as rows,
       count(*) filter (where member_key is null) as null_member_key,
       count(*) filter (where plan_key   is null) as null_plan_key,
       count(*) filter (where group_key  is null) as null_group_key,
       null::bigint                               as null_provider_key
from dbt_ssitoula.fact_enrollment f join r on r.model_name = 'fact_enrollment' and f.dbt_updated_at = r.ts
union all
select 'fact_billing', count(*),
       count(*) filter (where member_key is null), null, null, null
from dbt_ssitoula.fact_billing f join r on r.model_name = 'fact_billing' and f.dbt_updated_at = r.ts
union all
select 'fact_pcp_assignment', count(*),
       count(*) filter (where member_key is null), null, null,
       count(*) filter (where provider_key is null)
from dbt_ssitoula.fact_pcp_assignment f join r on r.model_name = 'fact_pcp_assignment' and f.dbt_updated_at = r.ts;


-- -----------------------------------------------------------------------------
-- 8. dim_member timeline sanity check (whole table, not just the last run)
-- Should return nothing. Each version must start the day after the previous
-- one ends (inclusive valid_to), never end before it starts, and every member
-- must have exactly one open version (valid_to NULL) -- the last one.
-- -----------------------------------------------------------------------------
select *
from (
    select member_id, member_key, valid_from, valid_to,
           lead(valid_from) over (partition by member_id order by valid_from)          as next_valid_from,
           count(*) filter (where valid_to is null) over (partition by member_id)       as open_versions,
           case
               when valid_to < valid_from                                   then 'inverted interval'
               when lead(valid_from) over (partition by member_id order by valid_from) is not null
                and lead(valid_from) over (partition by member_id order by valid_from) <> valid_to + 1
                                                                            then 'gap or overlap with next version'
               when lead(valid_from) over (partition by member_id order by valid_from) is null
                and valid_to is not null                                    then 'last version is closed'
           end as problem
    from dbt_ssitoula.dim_member
) t
where problem is not null or open_versions <> 1
order by member_id, valid_from;


-- -----------------------------------------------------------------------------
-- 9a. dim_member: every version of the members whose timeline the newest
-- load changed (best view for changed_records / late_arriving_record)
-- Members with at least one version delivered by the newest load, all their
-- versions in business-date order. Expect each version to start the day after
-- the previous one ends; the last one is current.
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts, last_load_id as lid
           from dbt_ssitoula.etl_control where model_name = 'dim_member'),
changed as (
    select distinct d.member_id
    from dbt_ssitoula.dim_member d, r
    where d.dbt_updated_at = r.ts
      and d.src_load_id = r.lid
)
select d.member_id,
       row_number() over (partition by d.member_id order by d.valid_from) as version,
       case when d.valid_to is null then 'current' else 'closed' end    as version_status,
       d.address_line1, d.city, d.zip_code, d.phone, d.email,
       d.valid_from, d.valid_to,
       d.src_load_id = r.lid                                              as from_newest_load,
       d.member_key
from dbt_ssitoula.dim_member d
join changed c on c.member_id = d.member_id
cross join r
order by d.member_id, d.valid_from;


-- -----------------------------------------------------------------------------
-- 9b. fact_enrollment: before / after for enrollments the last run updated
-- The fact is updated IN PLACE (one row per enrollment_id, no history), so
-- "before" comes from the previous raw load that carried the same
-- enrollment_id; "after" is the fact row as it is now.
-- -----------------------------------------------------------------------------
with r as (select last_run_at as ts from dbt_ssitoula.etl_control where model_name = 'fact_enrollment'),
after_rows as (
    select f.*
    from dbt_ssitoula.fact_enrollment f, r
    where f.dbt_updated_at = r.ts
),
before_rows as (
    select distinct on (x.enrollment_id)
           x.enrollment_id, x.termination_date, x.coverage_type, x.updated_at, x._dlt_load_id
    from raw.enrollment x
    join after_rows a on a.enrollment_id = x.enrollment_id
                     and x._dlt_load_id < a.src_load_id
    order by x.enrollment_id, x._dlt_load_id desc
)
select a.enrollment_id,
       b.termination_date::date as termination_before,
       a.termination_date       as termination_after,
       b.coverage_type          as coverage_before,
       a.coverage_type          as coverage_after,
       b._dlt_load_id           as before_load_id,
       a.src_load_id            as after_load_id
from after_rows a
join before_rows b on b.enrollment_id = a.enrollment_id
order by a.enrollment_id;


-- =============================================================================
-- 10. Duplicate records scenario
-- {"scenario": "duplicate_records", "changed_rows": 5} sends K existing
-- billing rows (default table premium_billing, K = changed_rows) TWICE in one
-- load. What should happen:
--   raw      -> 2K rows in the latest load, K distinct billing_ids, both copies
--               identical apart from dlt's own _dlt_id
--   staging  -> deduped to K rows, each flagged duplicate_billing_id_in_load
--   fact     -> still exactly one row per billing_id; the K rows are rewritten
--               with the same values (no duplicates, no new rows)
--   tests    -> nothing fails: the batch-scoped halting test is not built yet
-- If you passed "tables": "<other table>", swap premium_billing / billing_id
-- below for that table and its key.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 10a. Raw: duplicate keys inside the latest load
-- copies = how many times the key appears in that one load (expect 2).
-- distinct_payloads = 1 means the copies are exact duplicates; 2+ means the
-- same key arrived with different values (a conflict, not just a repeat).
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select x.billing_id,
       count(*)                                                          as copies,
       count(distinct (to_jsonb(x) - '_dlt_id' - '_dlt_load_id')::text) as distinct_payloads,
       string_agg(x._dlt_id, ', ')                                       as dlt_row_ids
from raw.premium_billing x, l
where x._dlt_load_id = l.lid
group by x.billing_id
having count(*) > 1
order by x.billing_id;


-- -----------------------------------------------------------------------------
-- 10b. Raw: the same check across ALL tables in the latest load (count only)
-- Tells you which table the scenario actually hit.
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select 'members' as raw_table, count(*) as duplicate_keys
from (select member_id from raw.members, l where _dlt_load_id = l.lid
      group by member_id having count(*) > 1) d
union all
select 'enrollment', count(*)
from (select enrollment_id from raw.enrollment, l where _dlt_load_id = l.lid
      group by enrollment_id having count(*) > 1) d
union all
select 'premium_billing', count(*)
from (select billing_id from raw.premium_billing, l where _dlt_load_id = l.lid
      group by billing_id having count(*) > 1) d
union all
select 'pcp_assignment', count(*)
from (select assignment_id from raw.pcp_assignment, l where _dlt_load_id = l.lid
      group by assignment_id having count(*) > 1) d
union all
select 'groups', count(*)
from (select group_id from raw.groups, l where _dlt_load_id = l.lid
      group by group_id having count(*) > 1) d
union all
select 'plans', count(*)
from (select plan_id from raw.plans, l where _dlt_load_id = l.lid
      group by plan_id having count(*) > 1) d
union all
select 'pcp_reference', count(*)
from (select pcp_id from raw.pcp_reference, l where _dlt_load_id = l.lid
      group by pcp_id having count(*) > 1) d;


-- -----------------------------------------------------------------------------
-- 10c. Staging: the duplicate flag dbt raises
-- ONLY populated between the DAG's dbt_staging and dbt_core tasks -- after
-- dbt_core the bookmark moves and the view is empty. The second query
-- recomputes the same flag straight from raw so you can see it any time.
-- -----------------------------------------------------------------------------
select billing_id, dq_issues, src_load_id
from dbt_ssitoula.stg_billing
where dq_issues like '%duplicate_billing_id_in_load%'
order by billing_id;

with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select billing_id,
       count(*) over (partition by billing_id, _dlt_load_id) as dup_count_in_load,
       case when count(*) over (partition by billing_id, _dlt_load_id) > 1
            then 'duplicate_billing_id_in_load' end           as would_be_flagged
from raw.premium_billing, l
where _dlt_load_id = l.lid
order by dup_count_in_load desc, billing_id;


-- -----------------------------------------------------------------------------
-- 10d. Fact: the duplicated ids are still ONE row each, rewritten this run
-- fact_rows must be 1. rewritten_last_run = true shows dbt re-wrote it.
-- values_unchanged compares the fact to the previous raw copy of the row.
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0),
r as (select last_run_at as ts from dbt_ssitoula.etl_control where model_name = 'fact_billing'),
dup_ids as (
    select billing_id
    from raw.premium_billing, l
    where _dlt_load_id = l.lid
    group by billing_id
    having count(*) > 1
),
prev as (
    select distinct on (x.billing_id) x.billing_id, x.premium_amount, x.payment_status
    from raw.premium_billing x
    join dup_ids d on d.billing_id = x.billing_id, l
    where x._dlt_load_id < l.lid
    order by x.billing_id, x._dlt_load_id desc
)
select d.billing_id,
       (select count(*) from dbt_ssitoula.fact_billing f where f.billing_id = d.billing_id) as fact_rows,
       f.dbt_updated_at = r.ts                                                            as rewritten_last_run,
       f.premium_amount, f.payment_status,
       (f.premium_amount = p.premium_amount and f.payment_status = p.payment_status)      as values_unchanged
from dup_ids d
cross join r
left join dbt_ssitoula.fact_billing f on f.billing_id = d.billing_id
left join prev p on p.billing_id = d.billing_id
order by d.billing_id;


-- -----------------------------------------------------------------------------
-- 10e. Whole-fact uniqueness (should return nothing)
-- The same guarantee the unique_fact_billing_billing_id test checks.
-- -----------------------------------------------------------------------------
select billing_id, count(*) as rows
from dbt_ssitoula.fact_billing
group by billing_id
having count(*) > 1;


-- =============================================================================
-- 11. Invalid status code scenario
-- {"scenario": "invalid_status_code", "new_rows": 5} sends N NEW enrollments
-- (ids ENR0099xxxxx, for existing members, effective_date = run date) with
-- coverage_type = 'INVALID'. What should happen:
--   raw      -> N enrollment rows in the latest load
--   staging  -> the rows pass through (is_valid stays TRUE -- a bad code is a
--               business-rule problem, not a structural one)
--   test     -> accepted_values on stg_enrollment.coverage_type (error
--               severity) FAILS -> test_staging red, retried, then alert
--   core     -> dbt_core / test_core never run (upstream_failed). Bookmarks do
--               not move, so the bad rows STAY in stg_enrollment -- unlike
--               every other scenario, the staging view is NOT empty afterwards
--   next run -> fails at test_staging again, every run, until resolved
--
-- Note section 0 will show dim/fact last_run_at from the PREVIOUS run --
-- expected here, since dbt_core did not run.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 11a. Raw: the enrollment rows the latest load brought in
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select x.enrollment_id, x.member_id, x.coverage_type, x.effective_date, x.plan_id, x.group_id
from raw.enrollment x, l
where x._dlt_load_id = l.lid
order by x.enrollment_id;


-- -----------------------------------------------------------------------------
-- 11b. Staging: what is waiting in stg_enrollment right now
-- Populated because dbt_core never consumed the batch.
-- -----------------------------------------------------------------------------
select enrollment_id, member_id, coverage_type, is_valid, dq_issues, src_load_id
from dbt_ssitoula.stg_enrollment
order by enrollment_id;


-- -----------------------------------------------------------------------------
-- 11c. The failing test, reproduced
-- Essentially the SQL dbt runs for accepted_values: any value outside the
-- list is a failure (NULLs are NOT caught here -- not_null covers those).
-- -----------------------------------------------------------------------------
select coverage_type, count(*) as rows
from dbt_ssitoula.stg_enrollment
where coverage_type not in ('Commercial', 'Medicare Advantage', 'Medicaid', 'COBRA')
group by coverage_type;


-- -----------------------------------------------------------------------------
-- 11d. Pipeline blocked? Bookmark vs newest load, per model
-- pending = true means that model has NOT consumed the newest load. After this
-- scenario, every dim/fact should be pending.
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select e.model_name,
       e.last_load_id,
       l.lid                      as newest_load,
       e.last_load_id < l.lid     as pending,
       e.last_run_at
from dbt_ssitoula.etl_control e, l
order by e.model_name;


-- -----------------------------------------------------------------------------
-- 11e. Fact: the bad enrollments did NOT reach fact_enrollment
-- in_fact must be false for every row while the pipeline is blocked.
-- member_in_dim shows whether the referenced member exists (the scenario picks
-- existing members, which can include a seeded MBR_ORPHAN_* id).
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select x.enrollment_id, x.member_id, x.coverage_type,
       exists (select 1 from dbt_ssitoula.fact_enrollment f
               where f.enrollment_id = x.enrollment_id)                      as in_fact,
       exists (select 1 from dbt_ssitoula.dim_member m
               where m.member_id = x.member_id and m.valid_to is null)        as member_in_dim
from raw.enrollment x, l
where x._dlt_load_id = l.lid
order by x.enrollment_id;


-- -----------------------------------------------------------------------------
-- 11f. AFTER you unblock with "Mark as success" on test_staging:
-- dbt_core loads the batch as-is, so the bad codes land in the fact. This
-- shows them (expect N rows). Empty while the pipeline is still blocked.
-- -----------------------------------------------------------------------------
select f.enrollment_id, m.member_id, f.coverage_type, f.effective_date, f.dbt_updated_at
from dbt_ssitoula.fact_enrollment f
left join dbt_ssitoula.dim_member m on m.member_key = f.member_key
where f.coverage_type not in ('Commercial', 'Medicare Advantage', 'Medicaid', 'COBRA')
order by f.enrollment_id;

-- =============================================================================
-- 12. Late-arriving record scenario
-- {"scenario": "late_arriving_record", "changed_rows": 5} sends N existing
-- members with an address change (Corrected ..., Rivertown, 54321) whose
-- updated_at is backdated 30 days. What should happen:
--   raw      -> N member rows in the latest load, updated_at = run date - 30d
--   staging  -> stg_members carries each of those members' FULL history
--   dim      -> each member's timeline is rebuilt by business date: the
--               correction becomes a version starting run date - 30d, slotted
--               BEFORE any newer version already loaded (e.g. a Newtown change
--               from changed_records), never after it
--   facts    -> unchanged by this scenario (members only)
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 12a. Raw: what the late load sent, and how late each row is
-- days_late = load date - business date of the change.
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0)
select x.member_id, x.address_line1, x.city, x.zip_code,
       (x.updated_at at time zone 'America/Chicago')::date               as changed_on,
       to_timestamp(split_part(x._dlt_load_id, '.', 1)::numeric)::date   as loaded_on,
       to_timestamp(split_part(x._dlt_load_id, '.', 1)::numeric)::date
         - (x.updated_at at time zone 'America/Chicago')::date           as days_late
from raw.members x, l
where x._dlt_load_id = l.lid
order by x.member_id;


-- -----------------------------------------------------------------------------
-- 12b. dim_member: the full timeline of each member the late load touched
-- arrival_order = the order the versions were LOADED (1 = loaded first).
-- Rows are sorted by business date, so a late version shows up with a higher
-- arrival_order than the version after it: that is the out-of-order case, and
-- the timeline should still be continuous (sanity column = 'ok').
-- -----------------------------------------------------------------------------
with l as (select max(load_id) as lid from raw._dlt_loads where status = 0),
late_members as (
    select distinct x.member_id
    from raw.members x, l
    where x._dlt_load_id = l.lid
)
select d.member_id,
       row_number() over (partition by d.member_id order by d.valid_from)  as version,
       dense_rank() over (partition by d.member_id order by d.src_load_id) as arrival_order,
       d.address_line1, d.city, d.zip_code,
       d.valid_from, d.valid_to,
       case when d.valid_to is null then 'current' else 'closed' end      as version_status,
       to_timestamp(split_part(d.src_load_id, '.', 1)::numeric)            as loaded_at,
       case
           when lead(d.valid_from) over (partition by d.member_id order by d.valid_from) is null
                then case when d.valid_to is null then 'ok' else 'last version closed!' end
           when lead(d.valid_from) over (partition by d.member_id order by d.valid_from) = d.valid_to + 1
                then 'ok'
           else 'GAP/OVERLAP!'
       end                                                                 as sanity
from dbt_ssitoula.dim_member d
join late_members m using (member_id)
order by d.member_id, d.valid_from;


-- -----------------------------------------------------------------------------
-- 12c. Out-of-order members only: versions that arrived AFTER a version dated
-- later than them. These are the cases the old close-and-append dim_member
-- corrupted (inverted / overlapping intervals). Empty = the late changes all
-- landed at the end of their member's timeline (plain backdated changes).
-- -----------------------------------------------------------------------------
select member_id, valid_from, valid_to, city,
       src_load_id                                          as this_version_load,
       next_version_load,
       next_valid_from                                       as next_version_starts
from (
    select d.*,
           lead(d.src_load_id) over (partition by d.member_id order by d.valid_from) as next_version_load,
           lead(d.valid_from)  over (partition by d.member_id order by d.valid_from) as next_valid_from
    from dbt_ssitoula.dim_member d
) t
where src_load_id > next_version_load
order by member_id, valid_from;
