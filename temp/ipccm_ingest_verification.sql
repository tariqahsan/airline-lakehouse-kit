-- =============================================================================
-- ipccm_ingest_verification.sql
-- Verification queries for each step of ingest_ipccm_vrf_routes.py.
-- Run after the job. Each query is tagged "-- @name"; run them one at a time.
-- "Expect" says what a healthy run returns. Queries named *_FAILS should return 0 rows
-- (or a count of 0); any row they return is a problem to investigate.
-- Example router: UJEWWPA030, VRF DKL300316 (NIPR), subnet 131.67.159.0/27.
-- =============================================================================
USE CATALOG databricks_catalog_prod_oe1;
USE SCHEMA global_routing;


-- =============================================================================
-- STEP 0. Configuration: the tables and the landing folder exist
-- =============================================================================

-- @name V0a_tables_exist
-- Expect 5 rows: bronze_ipccm_route, silver_ipccm_vrf_route, ipccm_ingest_log,
-- gold_ipccm_prefix_site_map, gold_ipccm_vrf_summary.
SHOW TABLES LIKE '*ipccm*';

-- @name V0b_landing_files
-- Expect the weekly tars you uploaded, e.g. show-commands_20261128.tar, about 158 MB.
LIST '/Volumes/databricks_catalog_prod_oe1/global_routing/ipccm_show_commands';

-- @name V0c_lookup_tables
-- Expect both counts > 0 (build_gold needs them).
SELECT (SELECT COUNT(*) FROM silver_router_ports)       AS router_ports_rows,
       (SELECT COUNT(*) FROM gold_dodnet_ccsd_vrf_map)  AS dodnet_map_rows;


-- =============================================================================
-- STEP 1. discover(): which files were found in each tar, and what happened to them
-- =============================================================================

-- @name V1a_files_per_archive
-- (source_format: IOSXR_SHOW_ROUTE = Cisco "show route vrf all"; JUNOS_FWD_TABLE = Juniper
--  "show route forwarding-table". Tables loaded before 16 Dec 2026 have no value = Cisco.)
-- One row per tar. Expect routers_found close to the router count in the tar
-- (about 900 for a full week), most of them LOADED.
SELECT archive, snapshot_date, coalesce(source_format, 'IOSXR_SHOW_ROUTE') AS source_format,
       COUNT(*)                         AS routers_found,
       COUNT_IF(status = 'LOADED')      AS loaded,
       COUNT_IF(status = 'LOGIN_ERROR') AS login_error,
       COUNT_IF(status = 'NO_ROUTES')   AS no_routes,
       MAX(logged_at)                   AS last_logged
FROM ipccm_ingest_log
GROUP BY ALL
ORDER BY snapshot_date DESC;

-- @name V1b_name_parse_FAILS
-- Router and date are taken from the file name (_router_from, _date_from).
-- Expect 0 rows: every source_file contains its own router name and date.
SELECT snapshot_date, router, source_file
FROM ipccm_ingest_log
WHERE NOT contains(upper(source_file), router)
   OR NOT contains(source_file, date_format(snapshot_date, 'yyyyMMdd'));

-- @name V1c_example_router
-- Expect one row per week for UJEWWPA030, status LOADED, about 102,000 routes, 45 VRFs.
SELECT snapshot_date, router, status, route_rows, vrf_count, unparsed_lines, source_file
FROM ipccm_ingest_log
WHERE router = 'UJEWWPA030'
ORDER BY snapshot_date DESC;


-- =============================================================================
-- STEP 2. parse_route_text(): each route line became one correct row
-- =============================================================================

-- @name V2a_unparsed_lines
-- Lines the parser could not read, per loaded router file. Expect 0 rows; any router
-- listed here has a line format the parser does not know (e.g. IPv6).
-- (A LOGIN_ERROR file's error text also counts as unparsed, so those are excluded.)
SELECT snapshot_date, router, unparsed_lines, route_rows
FROM ipccm_ingest_log
WHERE status = 'LOADED' AND unparsed_lines > 0
ORDER BY unparsed_lines DESC;

-- @name V2b_log_vs_bronze_FAILS
-- route_rows in the log must equal the rows written to bronze for that router-date.
-- Expect 0 rows.
WITH b AS (SELECT snapshot_date, router, COUNT(*) AS bronze_rows
           FROM bronze_ipccm_route GROUP BY snapshot_date, router)
SELECT l.snapshot_date, l.router, l.route_rows, b.bronze_rows
FROM ipccm_ingest_log l JOIN b USING (snapshot_date, router)
WHERE l.status = 'LOADED' AND l.route_rows <> b.bronze_rows;

-- @name V2c_example_lines
-- The example subnet as parsed (Cisco). For Juniper, try router 'UJEPELM030',
-- prefix '131.63.24.29/32' (circuit XAFL, ge-2/2/9.400).
-- The example subnet as parsed. Expect 3 rows on UJEWWPA030 (one per VRF that has it):
-- DKL300316 via 33.42.22.50 [20/0], DKL300299 via 33.42.22.54 [20/0],
-- DKL300249 via 33.20.0.12 [200/0] next_hop_in_default_vrf = true.
SELECT snapshot_date, vrf, line_no, route_code, prefix, admin_distance, metric,
       next_hop, next_hop_in_default_vrf, age_text, interface, raw_line
FROM bronze_ipccm_route
WHERE router = 'UJEWWPA030' AND prefix = '131.67.159.0/27'
  AND snapshot_date = (SELECT max(snapshot_date) FROM bronze_ipccm_route WHERE router = 'UJEWWPA030')
ORDER BY line_no;

-- @name V2d_reparse_FAILS
-- Independent re-parse in SQL: pull prefix, [distance/metric] and next hop out of raw_line
-- with regexp_extract and compare with the parsed columns. Expect mismatches = 0.
-- Cisco lines: 'B    131.67.159.0/27 [20/0] via 33.42.22.50, 9w4d'
-- Juniper lines: '131.63.24.29/32    user     0 33.80.143.14   ucst  1375  5 ge-2/2/9.400'
--   (Juniper next hop is only kept for customer routes, so only those are compared)
WITH x AS (
  SELECT coalesce(source_format, 'IOSXR_SHOW_ROUTE') AS fmt, prefix, admin_distance, next_hop, route_code,
         next_hop_in_default_vrf, raw_line,
         CASE WHEN coalesce(source_format, 'IOSXR_SHOW_ROUTE') = 'IOSXR_SHOW_ROUTE'
              THEN regexp_extract(raw_line, '^[A-Za-z*]+ +([0-9.]+/[0-9]+)', 1)
              ELSE regexp_extract(raw_line, '^([0-9.]+/[0-9]+) ', 1) END                 AS sql_prefix,
         regexp_extract(raw_line, '\\[([0-9]+)/[0-9]+\\]', 1)                          AS sql_ad,
         CASE WHEN coalesce(source_format, 'IOSXR_SHOW_ROUTE') = 'IOSXR_SHOW_ROUTE'
              THEN regexp_extract(raw_line, 'via ([0-9]+[.][0-9]+[.][0-9]+[.][0-9]+)', 1)
              ELSE regexp_extract(raw_line, '^[0-9./]+ +user +[0-9]+ +([0-9]+[.][0-9]+[.][0-9]+[.][0-9]+) ', 1) END AS sql_next_hop
  FROM bronze_ipccm_route
  WHERE path_index = 0
)
SELECT fmt, COUNT(*) AS rows_checked,
       COUNT_IF(sql_prefix <> prefix AND prefix <> '0.0.0.0/0')                   AS prefix_mismatches,
       COUNT_IF(sql_ad <> '' AND CAST(sql_ad AS INT) <> admin_distance)           AS distance_mismatches,
       COUNT_IF(sql_next_hop <> coalesce(next_hop, '')
                AND NOT (fmt = 'JUNOS_FWD_TABLE' AND (next_hop_in_default_vrf OR route_code <> 'B'))) AS next_hop_mismatches
FROM x GROUP BY fmt;

-- @name V2e_multipath
-- Routes with more than one path (indented continuation lines, path_index > 0).
-- Expect a few, mostly connected routes on nV satellite links.
SELECT router, vrf, prefix, COUNT(*) AS paths, collect_list(interface) AS interfaces
FROM bronze_ipccm_route
WHERE router = 'UJEWWPA030'
  AND snapshot_date = (SELECT max(snapshot_date) FROM bronze_ipccm_route WHERE router = 'UJEWWPA030')
GROUP BY router, vrf, prefix
HAVING COUNT(*) > 1
ORDER BY paths DESC
LIMIT 20;


-- =============================================================================
-- STEP 3. to_silver(): IP ranges, route kinds and exit ports are right
-- =============================================================================

-- @name V3a_bronze_vs_silver_FAILS
-- Bronze and silver are written from the same DataFrame. Expect 0 rows.
WITH b AS (SELECT snapshot_date, router, COUNT(*) n FROM bronze_ipccm_route GROUP BY ALL),
     s AS (SELECT snapshot_date, router, COUNT(*) n FROM silver_ipccm_vrf_route GROUP BY ALL)
SELECT coalesce(b.snapshot_date, s.snapshot_date) AS snapshot_date,
       coalesce(b.router, s.router) AS router, b.n AS bronze_rows, s.n AS silver_rows
FROM b FULL OUTER JOIN s ON b.snapshot_date = s.snapshot_date AND b.router = s.router
WHERE b.n IS NULL OR s.n IS NULL OR b.n <> s.n;

-- @name V3b_ip_range_FAILS
-- Recompute ip_start / ip_end from the prefix text in SQL. Expect 0.
WITH x AS (
  SELECT ip_start, ip_end,
         CAST(split(split(prefix, '/')[0], '[.]')[0] AS BIGINT) * 16777216
       + CAST(split(split(prefix, '/')[0], '[.]')[1] AS BIGINT) * 65536
       + CAST(split(split(prefix, '/')[0], '[.]')[2] AS BIGINT) * 256
       + CAST(split(split(prefix, '/')[0], '[.]')[3] AS BIGINT)            AS addr,
         CAST(split(prefix, '/')[1] AS INT)                                AS len
  FROM silver_ipccm_vrf_route
)
SELECT COUNT(*) AS rows_checked,
       COUNT_IF(ip_end - ip_start + 1 <> CAST(pow(2, 32 - len) AS BIGINT)) AS size_mismatches,
       COUNT_IF(addr < ip_start OR addr > ip_end)                           AS address_outside_range
FROM x;

-- @name V3c_route_kinds
-- Route counts by kind for the example router's latest snapshot.
-- Expect mostly REMOTE_PE, a few thousand CE_LEARNED_BGP, a few dozen PE_CE_LINK.
SELECT route_kind, protocol, COUNT(*) AS routes,
       COUNT_IF(attachment_interface IS NOT NULL) AS with_exit_port
FROM silver_ipccm_vrf_route
WHERE router = 'UJEWWPA030'
  AND snapshot_date = (SELECT max(snapshot_date) FROM silver_ipccm_vrf_route WHERE router = 'UJEWWPA030')
GROUP BY route_kind, protocol
ORDER BY routes DESC;

-- @name V3d_kind_rules_FAILS
-- Each kind must follow its rule (see Step 3 in the walkthrough). Expect 0 rows.
SELECT route_kind, route_code, next_hop_in_default_vrf, COUNT(*) AS routes
FROM silver_ipccm_vrf_route
WHERE (route_kind = 'REMOTE_PE'      AND NOT (protocol = 'BGP' AND next_hop_in_default_vrf))
   OR (route_kind = 'CE_LEARNED_BGP' AND NOT (protocol = 'BGP' AND NOT next_hop_in_default_vrf))
   OR (route_kind = 'PE_CE_LINK'     AND protocol <> 'CONNECTED')
   OR (route_kind = 'LOCAL_ADDRESS'  AND protocol <> 'LOCAL')
   OR (route_kind = 'DEFAULT_ROUTE'  AND prefix <> '0.0.0.0/0')
GROUP BY ALL;

-- @name V3e_exit_port_FAILS
-- Every route resolved by CONNECTED_SUBNET must have its next hop inside the connected
-- link it was given, on the same router, VRF and snapshot. Expect 0.
SELECT COUNT(*) AS resolved_routes,
       COUNT_IF(c.prefix IS NULL)                                     AS link_not_found,
       COUNT_IF(r.next_hop_int NOT BETWEEN c.ip_start AND c.ip_end)   AS next_hop_outside_link,
       COUNT_IF(r.attachment_interface <> c.interface)                AS port_differs
FROM silver_ipccm_vrf_route r
LEFT JOIN silver_ipccm_vrf_route c
  ON  c.snapshot_date = r.snapshot_date AND c.router = r.router AND c.vrf = r.vrf
  AND c.route_kind = 'PE_CE_LINK' AND c.prefix = r.attachment_subnet
WHERE r.attachment_method = 'CONNECTED_SUBNET';

-- @name V3f_unresolved_customer_routes
-- Customer routes with no exit port (next hop not on any connected link in that VRF).
-- Expect few or none; any listed are worth a look.
SELECT snapshot_date, router, vrf, prefix, next_hop, route_kind
FROM silver_ipccm_vrf_route
WHERE route_kind IN ('CE_LEARNED_BGP', 'STATIC') AND attachment_interface IS NULL
ORDER BY router, vrf
LIMIT 50;


-- =============================================================================
-- STEP 4. load_routes(): no duplicates, login errors not loaded, log consistent
-- =============================================================================

-- @name V4a_duplicates_FAILS
-- A re-load must replace rows, never duplicate them. Expect 0 rows.
SELECT snapshot_date, router, line_no, COUNT(*) AS copies
FROM bronze_ipccm_route
GROUP BY snapshot_date, router, line_no
HAVING COUNT(*) > 1
LIMIT 20;

-- @name V4b_not_loaded_FAILS
-- Files logged as LOGIN_ERROR or NO_ROUTES must have no rows in bronze. Expect 0 rows.
SELECT l.snapshot_date, l.router, l.status, COUNT(b.line_no) AS bronze_rows
FROM ipccm_ingest_log l
JOIN bronze_ipccm_route b USING (snapshot_date, router)
WHERE l.status <> 'LOADED'
GROUP BY ALL;

-- @name V4c_login_errors
-- Routers whose collector could not log in, newest first. Informational.
SELECT snapshot_date, router, status, source_file, logged_at
FROM ipccm_ingest_log
WHERE status <> 'LOADED'
ORDER BY snapshot_date DESC, router;

-- @name V4d_write_history
-- One WRITE per batch of 25 routers per run, plus DELETEs from retention and re-loads.
DESCRIBE HISTORY bronze_ipccm_route LIMIT 20;


-- =============================================================================
-- STEP 5. apply_retention(): only the last 13 weeks are kept
-- =============================================================================

-- @name V5a_snapshots_kept
-- Expect weeks_kept <= 14 and oldest no earlier than newest minus 91 days.
SELECT 'bronze' AS tbl, COUNT(DISTINCT snapshot_date) AS weeks_kept,
       MIN(snapshot_date) AS oldest, MAX(snapshot_date) AS newest,
       date_sub(MAX(snapshot_date), 91) AS cutoff
FROM bronze_ipccm_route
UNION ALL
SELECT 'silver', COUNT(DISTINCT snapshot_date), MIN(snapshot_date), MAX(snapshot_date),
       date_sub(MAX(snapshot_date), 91)
FROM silver_ipccm_vrf_route;

-- @name V5b_retention_FAILS
-- Rows older than the cutoff are allowed only as a router's single newest snapshot.
-- Expect 0 rows.
WITH t AS (SELECT router, snapshot_date FROM silver_ipccm_vrf_route GROUP BY ALL),
     lim AS (SELECT date_sub(MAX(snapshot_date), 91) AS cutoff FROM t),
     last AS (SELECT router, MAX(snapshot_date) AS newest FROM t GROUP BY router)
SELECT t.router, t.snapshot_date, last.newest
FROM t JOIN last USING (router) CROSS JOIN lim
WHERE t.snapshot_date < lim.cutoff AND t.snapshot_date <> last.newest;


-- =============================================================================
-- STEP 6. build_gold(): latest snapshot per router, correct joins, no row blow-up
-- =============================================================================

-- @name V6a_latest_snapshot_FAILS
-- Gold must use each router's newest silver snapshot. Expect 0 rows.
WITH s AS (SELECT router, MAX(snapshot_date) AS silver_latest FROM silver_ipccm_vrf_route GROUP BY router),
     g AS (SELECT router, MIN(snapshot_date) AS gmin, MAX(snapshot_date) AS gmax
           FROM gold_ipccm_prefix_site_map GROUP BY router)
SELECT g.router, g.gmin, g.gmax, s.silver_latest
FROM g JOIN s USING (router)
WHERE g.gmin <> s.silver_latest OR g.gmax <> s.silver_latest;

-- @name V6b_carried_forward
-- Routers shown from an earlier week (login error or missing this week).
SELECT router, snapshot_date, newest_snapshot_date,
       datediff(newest_snapshot_date, snapshot_date) AS days_behind, COUNT(*) AS subnets
FROM gold_ipccm_prefix_site_map
WHERE is_carried_forward
GROUP BY ALL
ORDER BY days_behind DESC, router;

-- @name V6c_row_count_FAILS
-- Gold rows per router = silver customer routes with an exit port (latest snapshot),
-- minus exact duplicates. Joins must not add rows. Expect 0 rows.
WITH latest AS (SELECT router, MAX(snapshot_date) d FROM silver_ipccm_vrf_route GROUP BY router),
s AS (SELECT r.router, COUNT(DISTINCT r.vrf, r.prefix, r.attachment_interface, coalesce(r.next_hop, '')) AS expected
      FROM silver_ipccm_vrf_route r JOIN latest l ON r.router = l.router AND r.snapshot_date = l.d
      WHERE r.route_kind IN ('PE_CE_LINK', 'CE_LEARNED_BGP', 'STATIC') AND r.attachment_interface IS NOT NULL
      GROUP BY r.router),
g AS (SELECT router, COUNT(*) AS gold_rows FROM gold_ipccm_prefix_site_map GROUP BY router)
SELECT router, s.expected, g.gold_rows
FROM s FULL OUTER JOIN g USING (router)
WHERE coalesce(s.expected, -1) <> coalesce(g.gold_rows, -1);

-- @name V6d_match_rates
-- How much of gold matched the inventory and DoDNet map, per route kind.
-- Expect matched_to_circuit near subnets, mismatches 0.
SELECT route_kind, COUNT(*) AS subnets,
       COUNT_IF(vrf_ccsd IS NOT NULL)                   AS matched_to_circuit,
       COUNT_IF(service_id_matches_inventory)           AS vrf_matches_inventory,
       COUNT_IF(next_hop_matches_inventory_ip)          AS next_hop_matches_inventory,
       COUNT_IF(service_id_matches_inventory = false
             OR next_hop_matches_inventory_ip = false)  AS mismatches,
       COUNT_IF(is_dodnet)                              AS on_dodnet
FROM gold_ipccm_prefix_site_map
GROUP BY route_kind ORDER BY route_kind;

-- @name V6e_example_gold_row
-- Expect vrf_ccsd 75P3, inventory IP 33.42.22.50, both checks true, site A124.
SELECT router, vrf, prefix, next_hop, attachment_interface, vrf_ccsd, inventory_ip_address,
       service_id_matches_inventory, next_hop_matches_inventory_ip,
       dodnet_site_identifiers, vrfs_with_same_prefix, is_carried_forward
FROM gold_ipccm_prefix_site_map
WHERE router = 'UJEWWPA030' AND prefix = '131.67.159.0/27';

-- @name V6f_summary_vs_silver_FAILS
-- gold_ipccm_vrf_summary counts must equal a direct count of silver (latest snapshot).
-- Expect 0 rows.
WITH latest AS (SELECT router, MAX(snapshot_date) d FROM silver_ipccm_vrf_route GROUP BY router),
s AS (SELECT r.router, r.vrf, COUNT(*) AS route_paths,
             COUNT_IF(r.route_kind = 'CE_LEARNED_BGP') AS ce_learned_bgp,
             COUNT_IF(r.route_kind = 'REMOTE_PE')      AS remote_pe
      FROM silver_ipccm_vrf_route r JOIN latest l ON r.router = l.router AND r.snapshot_date = l.d
      GROUP BY r.router, r.vrf)
SELECT s.router, s.vrf, s.route_paths, v.route_paths AS summary_paths,
       s.ce_learned_bgp, v.ce_learned_bgp AS summary_ce, s.remote_pe, v.remote_pe AS summary_remote
FROM s JOIN gold_ipccm_vrf_summary v ON v.router = s.router AND v.vrf = s.vrf
WHERE s.route_paths <> v.route_paths OR s.ce_learned_bgp <> v.ce_learned_bgp OR s.remote_pe <> v.remote_pe;

-- @name V6g_example_summary
-- NIPR on UJEWWPA030. Expect about 40,000 route paths, ~113 CE-learned, 7 PE-CE links.
SELECT router, vrf, service_name, route_paths, pe_ce_link, ce_learned_bgp, static, remote_pe,
       remote_pe_count, local_interfaces, inventory_attachments, vrf_in_inventory
FROM gold_ipccm_vrf_summary
WHERE router = 'UJEWWPA030' AND vrf = 'DKL300316';


-- =============================================================================
-- STEP 7. main(): freshness
-- =============================================================================

-- @name V7a_freshness
-- Expect days_old <= 8 (IPCCM_MAX_AGE_DAYS). Above that, the job fails on purpose.
SELECT MAX(newest_snapshot_date) AS newest_capture,
       datediff(current_date(), MAX(newest_snapshot_date)) AS days_old,
       COUNT(DISTINCT router) AS routers,
       COUNT(DISTINCT CASE WHEN is_carried_forward THEN router END) AS carried_forward
FROM gold_ipccm_vrf_summary;

-- @name V7b_runs
-- One row per job run (log rows share a logged_at per run).
SELECT logged_at AS run_time, COUNT(*) AS files_logged,
       COUNT_IF(status = 'LOADED') AS loaded, COUNT_IF(status <> 'LOADED') AS not_loaded
FROM ipccm_ingest_log
GROUP BY logged_at
ORDER BY logged_at DESC
LIMIT 10;
