-- =============================================================================
-- DoDNet NIPR subnets: simple queries
-- Run each query on its own (highlight it, then Run selected).
--
-- How a subnet is tied to a DoDNet NIPR site (all three must agree):
--   1. same router                (p.router = d.router)
--   2. same router port           (p.attachment_interface = d.vrf_interface)
--   3. same VRF / service ID      (p.vrf = d.service_id, which for NIPR is DKL300316)
-- and the DoDNet row must be NIPR (d.service_name = 'NIPR').
-- Only customer subnets are kept (CE_LEARNED_BGP and STATIC); the small /30 link between
-- the DISA router and the customer router (PE_CE_LINK) is left out.
-- =============================================================================
USE CATALOG databricks_catalog_prod_oe1;
USE SCHEMA global_routing;


-- Q1. The list: every subnet behind a DoDNet NIPR circuit
SELECT d.site_identifier,
       d.des_agency,
       d.router,
       d.vrf_interface   AS port,
       d.vrf_ccsd        AS circuit,
       p.prefix          AS subnet,
       p.route_kind,
       p.snapshot_date
FROM gold_dodnet_ccsd_vrf_map d
JOIN gold_ipccm_prefix_site_map p
  ON  p.router = d.router
  AND p.attachment_interface = d.vrf_interface
  AND p.vrf = d.service_id
WHERE d.service_name = 'NIPR'
  AND p.route_kind IN ('CE_LEARNED_BGP', 'STATIC')
ORDER BY d.site_identifier, p.prefix;


-- Q2. Totals: how many sites, circuits and subnets Q1 finds
SELECT COUNT(DISTINCT d.site_identifier) AS sites,
       COUNT(DISTINCT d.vrf_ccsd)        AS circuits,
       COUNT(DISTINCT p.prefix)          AS subnets
FROM gold_dodnet_ccsd_vrf_map d
JOIN gold_ipccm_prefix_site_map p
  ON  p.router = d.router
  AND p.attachment_interface = d.vrf_interface
  AND p.vrf = d.service_id
WHERE d.service_name = 'NIPR'
  AND p.route_kind IN ('CE_LEARNED_BGP', 'STATIC');


-- Q3. One site: change 'A124' to any site_identifier
SELECT d.site_identifier, d.des_agency, d.router, d.vrf_interface AS port, d.vrf_ccsd AS circuit,
       p.prefix AS subnet, p.route_kind
FROM gold_dodnet_ccsd_vrf_map d
JOIN gold_ipccm_prefix_site_map p
  ON  p.router = d.router
  AND p.attachment_interface = d.vrf_interface
  AND p.vrf = d.service_id
WHERE d.service_name = 'NIPR'
  AND p.route_kind IN ('CE_LEARNED_BGP', 'STATIC')
  AND d.site_identifier = 'A124'
ORDER BY p.prefix;


-- Q4. DoDNet NIPR circuits with NO subnet found (the gaps).
-- Usual reasons: router not in this week's capture (e.g. Juniper), circuit not live,
-- or the site has no routes of its own.
SELECT d.site_identifier, d.des_agency, d.router, d.vrf_interface AS port, d.vrf_ccsd AS circuit,
       d.vrf_status
FROM gold_dodnet_ccsd_vrf_map d
LEFT JOIN gold_ipccm_prefix_site_map p
  ON  p.router = d.router
  AND p.attachment_interface = d.vrf_interface
  AND p.vrf = d.service_id
  AND p.route_kind IN ('CE_LEARNED_BGP', 'STATIC')
WHERE d.service_name = 'NIPR'
  AND p.prefix IS NULL
ORDER BY d.site_identifier;


-- Q5. Check: Q1 should agree with the is_dodnet flag the ingest sets.
-- Both numbers should be the same.
SELECT
  (SELECT COUNT(*)
   FROM gold_dodnet_ccsd_vrf_map d
   JOIN gold_ipccm_prefix_site_map p
     ON  p.router = d.router
     AND p.attachment_interface = d.vrf_interface
     AND p.vrf = d.service_id
   WHERE d.service_name = 'NIPR'
     AND p.route_kind IN ('CE_LEARNED_BGP', 'STATIC'))      AS rows_by_join,
  (SELECT COUNT(*)
   FROM gold_ipccm_prefix_site_map
   WHERE is_dodnet
     AND vrf = 'DKL300316'
     AND route_kind IN ('CE_LEARNED_BGP', 'STATIC'))         AS rows_by_flag;
-- If rows_by_join is larger: a shared (CEG) circuit serves several sites, so the join lists
-- the same subnet once per site. Compare with COUNT(DISTINCT ...) in Q2.
