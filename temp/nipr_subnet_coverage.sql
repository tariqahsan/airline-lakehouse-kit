-- =============================================================================
-- nipr_subnet_coverage.sql
-- Coverage, uniqueness, quality and usability of the NIPR subnets identified for
-- DoDNet sites from the IPCCM "show route vrf all" captures.
--
-- Answers Dr. Fransen's questions:
--   1. What percentage of DoDNet (NIPR) interfaces have identified subnets?      -> C1-C3
--   2. How unique are those subnets between sites?                              -> U1-U3
--   3. What is the quality and usability of the data?                           -> Q1-Q3, F1
--   One-row summary for the brief                                               -> S1
--
-- Inputs: gold_dodnet_ccsd_vrf_map (DoDNet site -> NIPR circuit/interface),
--         gold_ipccm_prefix_site_map, gold_ipccm_vrf_summary (IPCCM ingest),
--         current_flows_30min (F1 only).
-- Run C0 first, in the same SQL editor tab or notebook: it creates session views
-- the other queries use. Change TEMPORARY VIEW to VIEW to keep them permanently.
-- To check another service (EVoIP, DCMA L3VPN), change 'NIPR' in v_dn_if.
-- =============================================================================
USE CATALOG databricks_catalog_prod_oe1;
USE SCHEMA global_routing;


-- =============================================================================
-- C0. Session views
-- =============================================================================

-- @name C0a_view_dodnet_nipr_interfaces
-- One row per DoDNet NIPR circuit (VRF CCSD) with the sites it serves.
-- A customer-edge-gateway (CEG) circuit can serve several sites.
CREATE OR REPLACE TEMPORARY VIEW v_dn_if AS
SELECT vrf_ccsd,
       first(router, true)        AS router,
       first(vrf_interface, true) AS interface,
       first(service_id, true)    AS service_id,
       first(link_pattern, true)  AS link_pattern,
       concat_ws(',', array_sort(collect_set(site_identifier))) AS sites,
       size(collect_set(site_identifier))                       AS site_count,
       concat_ws(',', array_sort(collect_set(des_agency)))      AS agencies
FROM gold_dodnet_ccsd_vrf_map
WHERE service_name = 'NIPR' AND vrf_ccsd IS NOT NULL
GROUP BY vrf_ccsd;

-- @name C0b_view_nipr_customer_subnets
-- Every NIPR customer subnet the routers advertise (all customers, not only DoDNet),
-- latest capture per router.
CREATE OR REPLACE TEMPORARY VIEW v_nipr_subnets AS
SELECT g.*
FROM gold_ipccm_prefix_site_map g
WHERE g.route_kind IN ('CE_LEARNED_BGP', 'STATIC')
  AND g.vrf IN (SELECT DISTINCT service_id FROM v_dn_if WHERE service_id IS NOT NULL);

-- @name C0c_view_dodnet_nipr_subnets
-- NIPR subnets behind a DoDNet circuit, matched on router + interface
-- (independent of the vrf_ccsd lookup inside gold).
CREATE OR REPLACE TEMPORARY VIEW v_dn_subnets AS
SELECT i.vrf_ccsd, i.sites, i.site_count, i.agencies, s.router, s.vrf, s.attachment_interface,
       s.prefix, s.prefix_len, s.ip_start, s.ip_end, s.next_hop, s.route_kind, s.age_seconds,
       s.service_id_matches_inventory, s.next_hop_matches_inventory_ip, s.is_carried_forward,
       s.snapshot_date
FROM v_dn_if i
JOIN v_nipr_subnets s ON s.router = i.router AND s.attachment_interface = i.interface;


-- =============================================================================
-- C. COVERAGE: what share of DoDNet NIPR interfaces have identified subnets?
-- =============================================================================

-- @name C1_interface_coverage_funnel
-- Each stage needs the one before. The headline is pct_with_subnets.
WITH cap AS (SELECT DISTINCT router FROM gold_ipccm_vrf_summary),
link AS (SELECT DISTINCT router, attachment_interface AS interface
         FROM gold_ipccm_prefix_site_map WHERE route_kind = 'PE_CE_LINK'),
sub AS (SELECT router, attachment_interface AS interface, COUNT(*) AS subnets
        FROM v_nipr_subnets GROUP BY ALL),
f AS (SELECT i.*,
             i.interface IS NOT NULL                       AS in_inventory,
             cap.router IS NOT NULL                        AS router_captured,
             link.interface IS NOT NULL                    AS link_up,
             coalesce(sub.subnets, 0)                      AS subnets
      FROM v_dn_if i
      LEFT JOIN cap  ON cap.router = i.router
      LEFT JOIN link ON link.router = i.router AND link.interface = i.interface
      LEFT JOIN sub  ON sub.router = i.router AND sub.interface = i.interface)
SELECT COUNT(*)                                                    AS dodnet_nipr_interfaces,
       COUNT_IF(in_inventory)                                      AS in_router_inventory,
       COUNT_IF(in_inventory AND router_captured)                  AS router_in_ipccm_capture,
       COUNT_IF(in_inventory AND router_captured AND link_up)      AS link_up_in_capture,
       COUNT_IF(subnets > 0)                                       AS with_subnets,
       round(100.0 * COUNT_IF(subnets > 0) / COUNT(*), 1)          AS pct_with_subnets,
       round(100.0 * COUNT_IF(subnets > 0)
             / nullif(COUNT_IF(in_inventory AND router_captured), 0), 1) AS pct_of_captured_with_subnets,
       SUM(subnets)                                                AS total_subnets
FROM f;

-- @name C1b_coverage_by_vendor
-- Same funnel split by router vendor. Vendor comes from the capture format when the router
-- was captured, otherwise from interface naming in the router inventory (ge-/xe-/et- = Juniper).
WITH ven AS (
  SELECT router,
         CASE WHEN MAX(CASE WHEN interface RLIKE '^(ge|xe|et|ae)-[0-9]' THEN 1 ELSE 0 END) = 1
              THEN 'JUNIPER' ELSE 'CISCO/OTHER' END AS inventory_vendor
  FROM silver_router_ports GROUP BY router),
cap AS (SELECT router, MAX(newest_snapshot_date) AS newest, MAX(snapshot_date) AS captured_on,
               first(source_format, true) AS source_format
        FROM gold_ipccm_vrf_summary GROUP BY router),
sub AS (SELECT DISTINCT vrf_ccsd FROM v_dn_subnets)
SELECT coalesce(CASE cap.source_format WHEN 'JUNOS_FWD_TABLE' THEN 'JUNIPER'
                                       WHEN 'IOSXR_SHOW_ROUTE' THEN 'CISCO/OTHER' END,
                ven.inventory_vendor, 'UNKNOWN')                       AS vendor,
       COUNT(*)                                                        AS dodnet_nipr_interfaces,
       COUNT(cap.router)                                               AS router_captured,
       COUNT_IF(cap.captured_on < cap.newest)                          AS from_older_capture,
       COUNT_IF(i.vrf_ccsd IN (SELECT vrf_ccsd FROM sub))              AS with_subnets,
       round(100.0 * COUNT_IF(i.vrf_ccsd IN (SELECT vrf_ccsd FROM sub)) / COUNT(*), 1) AS pct_with_subnets
FROM v_dn_if i
LEFT JOIN ven ON ven.router = i.router
LEFT JOIN cap ON cap.router = i.router
GROUP BY 1 ORDER BY 1;

-- @name C2_site_coverage
-- Same question per site: a site counts as covered if any of its NIPR circuits has subnets.
WITH s AS (
  SELECT m.site_identifier, m.des_agency,
         MAX(CASE WHEN d.vrf_ccsd IS NOT NULL THEN 1 ELSE 0 END) AS covered
  FROM gold_dodnet_ccsd_vrf_map m
  LEFT JOIN (SELECT DISTINCT vrf_ccsd FROM v_dn_subnets) d ON d.vrf_ccsd = m.vrf_ccsd
  WHERE m.service_name = 'NIPR'
  GROUP BY m.site_identifier, m.des_agency)
SELECT des_agency, COUNT(*) AS nipr_sites, SUM(covered) AS sites_with_subnets,
       round(100.0 * SUM(covered) / COUNT(*), 1) AS pct
FROM s GROUP BY ROLLUP(des_agency)
ORDER BY des_agency NULLS FIRST;

-- @name C3_uncovered_interfaces
-- Every DoDNet NIPR circuit without subnets, with the first reason that applies.
WITH cap AS (SELECT DISTINCT router FROM gold_ipccm_vrf_summary),
link AS (SELECT DISTINCT router, attachment_interface AS interface
         FROM gold_ipccm_prefix_site_map WHERE route_kind = 'PE_CE_LINK'),
sub AS (SELECT DISTINCT vrf_ccsd FROM v_dn_subnets)
SELECT CASE WHEN i.interface IS NULL      THEN '1 NOT_IN_ROUTER_INVENTORY'
            WHEN cap.router IS NULL       THEN '2 ROUTER_NOT_IN_IPCCM_CAPTURE'
            WHEN link.interface IS NULL   THEN '3 NO_CONNECTED_LINK (down, shut or moved)'
            ELSE                               '4 LINK_UP_NO_CUSTOMER_ROUTES' END AS reason,
       COUNT(*) AS interfaces,
       concat_ws(', ', slice(array_sort(collect_list(concat(i.sites, ' ', i.vrf_ccsd))), 1, 15)) AS examples
FROM v_dn_if i
LEFT JOIN cap  ON cap.router = i.router
LEFT JOIN link ON link.router = i.router AND link.interface = i.interface
WHERE i.vrf_ccsd NOT IN (SELECT vrf_ccsd FROM sub)
GROUP BY 1 ORDER BY 1;


-- =============================================================================
-- U. UNIQUENESS: does a subnet point to exactly one site?
-- =============================================================================

-- @name U1_uniqueness_summary
-- Each DoDNet NIPR subnet is put in ONE class (first that applies):
--   SHARED_CEG_CIRCUIT     circuit serves several sites: subnet cannot be split by site
--   OTHER_DODNET_SITE      same or overlapping subnet also behind a different DoDNet site
--   ALSO_NON_DODNET        same or overlapping subnet also behind a non-DoDNet NIPR customer
--   SAME_SITE_OTHER_LEG    also advertised by the same site on another circuit (dual-homed; fine)
--   UNIQUE_TO_SITE         only this site's circuit has it
WITH o AS (
  SELECT a.vrf_ccsd, a.prefix,
         MAX(CASE WHEN b.dn_sites IS NOT NULL AND b.dn_sites <> a.sites THEN 1 ELSE 0 END) AS other_site,
         MAX(CASE WHEN b.dn_sites IS NULL THEN 1 ELSE 0 END)                             AS non_dodnet,
         MAX(CASE WHEN b.dn_sites = a.sites THEN 1 ELSE 0 END)                          AS same_site
  FROM v_dn_subnets a
  LEFT JOIN (SELECT s.*, i.sites AS dn_sites
             FROM v_nipr_subnets s
             LEFT JOIN v_dn_if i ON i.router = s.router AND i.interface = s.attachment_interface) b
    ON b.ip_start <= a.ip_end AND b.ip_end >= a.ip_start                     -- overlapping ranges
   AND NOT (b.router = a.router AND b.attachment_interface = a.attachment_interface)
  GROUP BY a.vrf_ccsd, a.prefix),
c AS (
  SELECT a.*, CASE WHEN a.site_count > 1 THEN 'SHARED_CEG_CIRCUIT'
                   WHEN o.other_site = 1 THEN 'OTHER_DODNET_SITE'
                   WHEN o.non_dodnet = 1 THEN 'ALSO_NON_DODNET'
                   WHEN o.same_site  = 1 THEN 'SAME_SITE_OTHER_LEG'
                   ELSE 'UNIQUE_TO_SITE' END AS uniqueness
  FROM v_dn_subnets a JOIN o ON o.vrf_ccsd = a.vrf_ccsd AND o.prefix = a.prefix)
SELECT uniqueness, COUNT(*) AS subnets,
       round(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_subnets,
       COUNT(DISTINCT sites) AS site_groups
FROM c GROUP BY uniqueness ORDER BY subnets DESC;

-- @name U2_subnets_shared_between_sites
-- The conflicts behind OTHER_DODNET_SITE: which sites claim the same or overlapping space.
SELECT a.sites AS site_a, a.prefix AS prefix_a, i.sites AS site_b, b.prefix AS prefix_b,
       CASE WHEN a.prefix = b.prefix THEN 'SAME'
            WHEN b.prefix_len < a.prefix_len THEN 'B_CONTAINS_A'
            ELSE 'A_CONTAINS_B' END AS relation,
       a.router AS router_a, b.router AS router_b
FROM v_dn_subnets a
JOIN v_nipr_subnets b
  ON b.ip_start <= a.ip_end AND b.ip_end >= a.ip_start
 AND NOT (b.router = a.router AND b.attachment_interface = a.attachment_interface)
JOIN v_dn_if i ON i.router = b.router AND i.interface = b.attachment_interface
WHERE i.sites <> a.sites AND a.sites < i.sites          -- each pair once
ORDER BY site_a, prefix_a
LIMIT 200;

-- @name U3_subnets_per_site
-- How many subnets each site has, and how much address space. Sites with only very
-- broad routes (e.g. a /8) are listed in Q1 instead.
WITH s AS (SELECT sites, COUNT(*) AS subnets, MIN(prefix_len) AS broadest,
                  SUM(CAST(pow(2, 32 - prefix_len) AS BIGINT)) AS addresses
           FROM v_dn_subnets GROUP BY sites)
SELECT COUNT(*) AS site_groups,
       MIN(subnets) AS min_subnets, percentile_approx(subnets, 0.5) AS median_subnets, MAX(subnets) AS max_subnets,
       percentile_approx(addresses, 0.5) AS median_addresses,
       COUNT_IF(subnets = 1) AS sites_with_one_subnet
FROM s;


-- =============================================================================
-- Q. QUALITY
-- =============================================================================

-- @name Q1_prefix_length_bands
-- Very broad prefixes (/0-/15) or a default route say little about where an IP is;
-- /24-/30 are typical site LANs; /31-/32 are single hosts or loopbacks.
SELECT CASE WHEN prefix_len = 0  THEN '0  default route'
            WHEN prefix_len <= 15 THEN '1  /1-/15 very broad'
            WHEN prefix_len <= 23 THEN '2  /16-/23 aggregate'
            WHEN prefix_len <= 30 THEN '3  /24-/30 site LAN'
            ELSE                       '4  /31-/32 host' END AS band,
       COUNT(*) AS subnets, COUNT(DISTINCT sites) AS site_groups,
       round(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM v_dn_subnets GROUP BY 1 ORDER BY 1;

-- @name Q2_quality_checks
-- One row of checks on the DoDNet NIPR subnets. Expect mismatches near 0.
SELECT COUNT(*)                                                   AS subnets,
       COUNT_IF(service_id_matches_inventory = false)             AS vrf_not_matching_inventory,
       COUNT_IF(next_hop_matches_inventory_ip = false)            AS next_hop_not_matching_inventory_ip,
       COUNT_IF(is_carried_forward)                               AS from_older_capture,
       COUNT_IF(age_seconds < 86400)                              AS younger_than_1_day,
       COUNT_IF(age_seconds >= 30 * 86400)                        AS stable_30_days_plus,
       COUNT_IF(ip_start BETWEEN 167772160 AND 184549375                         -- 10.0.0.0/8
             OR ip_start BETWEEN 2886729728 AND 2887778303                       -- 172.16.0.0/12
             OR ip_start BETWEEN 3232235520 AND 3232301055)       AS private_rfc1918,
       MIN(snapshot_date) AS oldest_capture, MAX(snapshot_date) AS newest_capture
FROM v_dn_subnets;

-- @name Q3_unresolved_on_dodnet_routers
-- Customer routes on routers that host DoDNet circuits but with no exit port, so they
-- cannot be tied to any circuit (next hop not on a connected link). Gaps in coverage.
SELECT s.router, s.vrf, COUNT(*) AS routes, concat_ws(', ', slice(collect_list(s.prefix), 1, 5)) AS examples,
       first(s.next_hop) AS a_next_hop
FROM silver_ipccm_vrf_route s
JOIN (SELECT router, MAX(snapshot_date) d FROM silver_ipccm_vrf_route GROUP BY router) l
  ON l.router = s.router AND l.d = s.snapshot_date
WHERE s.route_kind IN ('CE_LEARNED_BGP', 'STATIC') AND s.attachment_interface IS NULL
  AND s.vrf IN (SELECT DISTINCT service_id FROM v_dn_if WHERE service_id IS NOT NULL)
  AND s.router IN (SELECT DISTINCT router FROM v_dn_if)
GROUP BY s.router, s.vrf ORDER BY routes DESC;


-- =============================================================================
-- F. USABILITY: can flow IPs be tied to a DoDNet site?
-- =============================================================================

-- @name F1_flow_endpoint_attribution
-- Flow ends (source and destination IP) that fall in a DoDNet NIPR subnet, and whether
-- the flow path confirms the circuit (its VRF CCSD is a hop in Flow_Path).
WITH f AS (
  SELECT Flow_ID, Flow_Path, ip,
         CAST(split(ip, '[.]')[0] AS BIGINT) * 16777216 + CAST(split(ip, '[.]')[1] AS BIGINT) * 65536
       + CAST(split(ip, '[.]')[2] AS BIGINT) * 256      + CAST(split(ip, '[.]')[3] AS BIGINT) AS ip_int
  FROM (SELECT Flow_ID, Flow_Path, Source_IP AS ip FROM current_flows_30min
        UNION ALL
        SELECT Flow_ID, Flow_Path, Dest_IP FROM current_flows_30min) x
  WHERE ip RLIKE '^[0-9]+[.][0-9]+[.][0-9]+[.][0-9]+$'),
m AS (
  SELECT f.Flow_ID, f.ip, d.sites, d.vrf_ccsd,
         contains(f.Flow_Path, concat('(', d.vrf_ccsd, ',')) OR contains(f.Flow_Path, concat('( ', d.vrf_ccsd)) AS path_confirms
  FROM f JOIN v_dn_subnets d ON f.ip_int BETWEEN d.ip_start AND d.ip_end)
SELECT (SELECT COUNT(*) FROM f)                                  AS flow_ends,
       COUNT(DISTINCT Flow_ID, ip)                                AS ends_in_dodnet_nipr_subnet,
       COUNT(DISTINCT CASE WHEN path_confirms THEN concat(Flow_ID, ip) END) AS confirmed_by_flow_path,
       COUNT(DISTINCT sites)                                      AS dodnet_site_groups_seen
FROM m;


-- =============================================================================
-- S. ONE-ROW SCORECARD for the brief
-- =============================================================================

-- @name S1_scorecard
WITH i AS (SELECT COUNT(*) AS n FROM v_dn_if),
c AS (SELECT COUNT(DISTINCT vrf_ccsd) AS n FROM v_dn_subnets),
sites AS (SELECT COUNT(DISTINCT site_identifier) AS n FROM gold_dodnet_ccsd_vrf_map WHERE service_name = 'NIPR'),
sc AS (SELECT COUNT(DISTINCT m.site_identifier) AS n
       FROM gold_dodnet_ccsd_vrf_map m JOIN (SELECT DISTINCT vrf_ccsd FROM v_dn_subnets) d USING (vrf_ccsd)
       WHERE m.service_name = 'NIPR'),
s AS (SELECT COUNT(*) AS n, COUNT_IF(site_count > 1) AS ceg, COUNT_IF(prefix_len <= 15) AS broad,
             COUNT_IF(next_hop_matches_inventory_ip = false OR service_id_matches_inventory = false) AS mism
      FROM v_dn_subnets)
SELECT i.n AS nipr_interfaces, c.n AS interfaces_with_subnets, round(100.0 * c.n / i.n, 1) AS pct_interfaces,
       sites.n AS nipr_sites, sc.n AS sites_with_subnets, round(100.0 * sc.n / sites.n, 1) AS pct_sites,
       s.n AS subnets, s.ceg AS subnets_on_shared_ceg, s.broad AS very_broad_subnets,
       s.mism AS inventory_mismatches
FROM i, c, sites, sc, s;
