WITH vehicles AS (
    SELECT
        'P' AS source,
        rank() OVER (
            PARTITION BY veh.nav_org_id, veh.nav_da_id, veh.policy_nbr
            ORDER BY veh.eff_date DESC
        ) AS rnk,
        veh.nav_org_id,
        veh.nav_da_id,
        veh.insurer_id,
        veh.policy_nbr,
        veh.ppcc,
        veh.vehicle_reg_mark,
        veh.eff_date,
        veh.exp_date,
        veh.class_of_use,
        veh.created_on,
        veh.updated_on
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :personal_vehicle_table) veh

    UNION

    SELECT
        'F' AS source,
        rank() OVER (
            PARTITION BY veh.nav_org_id, veh.nav_da_id, veh.policy_nbr
            ORDER BY veh.on_date DESC
        ) AS rnk,
        veh.nav_org_id,
        veh.nav_da_id,
        veh.insurer_id,
        veh.policy_nbr,
        veh.ppcc,
        veh.vehicle_reg_mark,
        veh.on_date AS eff_date,
        veh.off_date AS exp_date,
        coalesce(veh.class_of_use, pol.class_of_use) AS class_of_use,
        veh.created_on,
        veh.updated_on
    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :fleet_vehicle_table) veh
    JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_table) pol
      ON pol.policy_nbr = veh.policy_nbr
     AND pol.nav_org_id = veh.nav_org_id
     AND pol.nav_da_id = veh.nav_da_id
     AND pol.eff_date <= veh.on_date
),
extract_data AS (
    SELECT DISTINCT
        replace(veh.vehicle_reg_mark, ' ', '') AS vrm,
        'Y' AS insurance,
        veh.policy_nbr,
        veh.ppcc,
        lcc.clu_category AS cou_code,
        cou.description AS cou_description,
        veh.eff_date,
        veh.exp_date,
        veh.source AS type,
        veh.insurer_id AS insurer,
        CASE WHEN veh.class_of_use IN ('004', '005', '008', '009') THEN 'Y' ELSE 'N' END AS usage_taxi_phv,
        CASE WHEN veh.class_of_use IN ('003', '005', '007', '009') THEN 'Y' ELSE 'N' END AS usage_goods,
        CASE
            WHEN veh.class_of_use IN ('002', '003', '004', '005', '006', '007', '008', '009', '010', '011', '012', '013')
            THEN 'Y' ELSE 'N'
        END AS usage_business,
        ph.p_h_name AS policyholder_name,
        CASE WHEN veh.source = 'P' THEN pnd.nm_dr_1_name ELSE fnd.nm_dr_1_name END AS named_driver_1,
        CASE WHEN veh.source = 'P' THEN pnd.nm_dr_2_name ELSE fnd.nm_dr_2_name END AS named_driver_2,
        CASE WHEN veh.source = 'P' THEN pnd.nm_dr_3_name ELSE fnd.nm_dr_3_name END AS named_driver_3,
        CASE WHEN veh.source = 'P' THEN pnd.nm_dr_4_name ELSE fnd.nm_dr_4_name END AS named_driver_4,
        CASE WHEN veh.source = 'P' THEN pnd.nm_dr_5_name ELSE fnd.nm_dr_5_name END AS named_driver_5,
        CASE WHEN veh.source = 'P' THEN pnd.nm_dr_6_name ELSE fnd.nm_dr_6_name END AS named_driver_6,
        veh.created_on,
        veh.updated_on
    FROM vehicles veh
    LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :clu_category_table) lcc
      ON lcc.clu_category = lpad(cast(veh.class_of_use AS string), 3, '0')
    LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :class_of_use_table) cou
      ON cou.clu_category = lcc.clu_code
    LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_holder_table) ph
      ON ph.policy_nbr = veh.policy_nbr
     AND ph.nav_org_id = veh.nav_org_id
     AND ph.nav_da_id = veh.nav_da_id
     AND ph.eff_date = veh.eff_date
     AND ph.exp_date = veh.exp_date
    LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :personal_named_driver_table) pnd
      ON pnd.policy_nbr = veh.policy_nbr
     AND pnd.vehicle_reg_mark = veh.vehicle_reg_mark
     AND pnd.nav_org_id = veh.nav_org_id
     AND pnd.nav_da_id = veh.nav_da_id
     AND pnd.eff_date = veh.eff_date
     AND pnd.exp_date = veh.exp_date
     AND pnd.ppcc = veh.ppcc
    LEFT JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :fleet_named_driver_table) fnd
      ON fnd.policy_nbr = veh.policy_nbr
     AND fnd.vehicle_reg_mark = veh.vehicle_reg_mark
     AND fnd.nav_org_id = veh.nav_org_id
     AND fnd.nav_da_id = veh.nav_da_id
     AND fnd.start_date <= veh.eff_date
     AND fnd.ppcc = veh.ppcc
    WHERE veh.rnk = 1
)
SELECT *
FROM extract_data
WHERE CAST(:watermark_value AS TIMESTAMP) IS NULL
   OR created_on > CAST(:watermark_value AS TIMESTAMP)
ORDER BY policy_nbr
