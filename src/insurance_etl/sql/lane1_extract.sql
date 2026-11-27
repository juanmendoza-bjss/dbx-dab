-- Parameterised current-policy extract query.
WITH
    cte_cou_category AS (
        SELECT 
            clu_category as cou_code,
            description as cou_description
        FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :clu_category_table)
    ),

    cte_ClassOFUseMapping AS ( 
        -- Insurer mappings
        SELECT 
            daorg.org_name,
            daorg.org_id, 
            lup.clu_code, 
            lup.clu_category, 
            lup.descr, 
            'Insurer' AS recordtype,
            lup.INSURER_ID
        FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :class_of_use_table) lup
        LEFT JOIN (
                SELECT DISTINCT
                    co.SUPPLIER_ID mid_org_unit_id,
                    co.ORG_ID,
                    co.org_name
                from IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) co
                union all
                select 
                    nif.insurer_id,
                    nif.org_id,
                    nif.org_name
                from IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :nav_insurer_family_table) nif
                left join IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) org on nif.ORG_ID = org.ORG_ID
                where org.org_Type = 'Insurer' --Insurers only
                ) daorg ON TRIM(daorg.mid_org_unit_id) = TRIM(lup.insurer_id)
    WHERE daorg.org_name IS NOT NULL
    UNION ALL
    -- DA mappings
    SELECT 
            daorg.org_name, 
            daorg.org_ID, 
            lup.clu_code, 
            lup.clu_category, 
            lup.descr, 
            'DA' AS recordtype,
            lup.INSURER_ID
        FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :class_of_use_table) lup
        LEFT JOIN (
            SELECT
                corg.MID_org_unit_id,
                corg.ORG_ID,
                co.org_name,
                corg.rel_type
            FROM IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_org_relation_table) corg
            LEFT JOIN IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) co ON co.org_id = corg.org_id
            WHERE corg.rel_type = 'LINKED-INSURER'
                ) daorg ON TRIM(daorg.mid_org_unit_id) = TRIM(lup.insurer_id)
    WHERE daorg.org_name IS NOT NULL
    ),

    cte_PersonalVehicles AS (
        SELECT 
            'P' as type,
            pv.NAV_ORG_ID,
            pv.INSURER_ID,
            pv.DA_ID,
            ins.ORG_NAME INSURER_NAME,
            pv.NAV_DA_ID,
            da.ORG_NAME DA_NAME,
            pv.POLICY_NBR,
            pv.PPCC,
            pp.POLICY_STATE,
            pv.VEHICLE_STATE,
            pv.VEHICLE_INSTEP_CD,
            pv.EFF_DATE,
            pv.EXP_DATE,
            pv.VEHICLE_REG_MARK,
            pv.FOREIGN_REG_IND,
            COALESCE(NULLIF(TRIM(pv.CLASS_OF_USE),'')) AS INSURER_COU_CODE,
            COALESCE(CoU_DAID.descr, CoU_InsurerID.descr) AS INSURER_COU_DESCRIPTION,
            COALESCE(CoU_DAID.clu_category, CoU_InsurerID.clu_category) AS MIB_COU_CODE,
            NULL AS MIB_COU_DESCRIPTION,
            CASE
                WHEN pv.NAV_DA_ID IS NOT NULL AND pv.NAV_DA_ID <> '' THEN 'NAV_DA_ID'
                ELSE 'NAV_INSURER_ID'
                END AS TypeofRecord,
            ROW_NUMBER() OVER (PARTITION BY pv.policy_nbr, pv.vehicle_reg_mark, pV.insurer_id, pv.da_id ORDER BY pv.created_on DESC) AS rn,
            pv.created_on as v_created_on,
            pv.updated_on as v_updated_on
        FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :personal_vehicle_table) pv
        JOIN IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_table) pp ON pp.NAV_ORG_ID = pv.NAV_ORG_ID 
                    AND pp.NAV_DA_ID = pv.NAV_DA_ID 
                    AND pp.POLICY_NBR = pv.POLICY_NBR 
                    AND pp.PPCC = pv.PPCC
                    AND pp.DATA_SOURCE_NAME = 'MID1' -- only personal policies needed here
                -- AND pp.policy_state = 'C' -- only interested in current policies  --  0001-VCC-defect fix - need all states
        LEFT JOIN IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) ins ON pv.NAV_ORG_ID = ins.ORG_ID
        LEFT JOIN IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) da ON pv.NAV_DA_ID = da.ORG_ID
        LEFT JOIN cte_ClassOFUseMapping CoU_InsurerID ON TRIM(CoU_InsurerID.clu_code) = TRIM(pv.CLASS_OF_USE)
                    AND TRIM(CoU_InsurerID.org_id) = TRIM(pv.NAV_ORG_ID)
        LEFT JOIN cte_ClassOFUseMapping CoU_DAID ON TRIM(CoU_DAID.clu_code) = TRIM(pv.CLASS_OF_USE)
                    AND TRIM(CoU_DAID.org_id) = TRIM(pv.NAV_DA_ID)
       WHERE 1=1 
         --AND pv.VEHICLE_STATE = 'C' -- Current policies only  --  0001-VCC-defect fix - need all states
    ),

    cte_FleetVehicles AS (
        select
            'F' as type,
            x.NAV_ORG_ID,
            x.INSURER_ID,
            x.DA_ID,
            x.INSURER_NAME,
            x.NAV_DA_ID,
            x.DA_NAME,
            x.POLICY_NBR,
            x.PPCC,
            x.POLICY_STATE,
            x.VEHICLE_STATE,
            x.VEHICLE_INSTEP_CD,
            x.ON_DATE AS EFF_DATE,
            x.OFF_DATE AS EXP_DATE,
            x.VEHICLE_REG_MARK,
            x.FOREIGN_REG_IND,
            x.CLASS_OF_USE AS INSURER_COU_CODE,
            COALESCE(CoU_DAID.descr, CoU_InsurerID.descr) AS INSURER_COU_DESCRIPTION,
            case
                when x.NAV_DA_ID <> '' and x.NAV_DA_ID is not null then CoU_DAID.clu_category
                when x.NAV_DA_ID = '' or x.NAV_DA_ID is null then CoU_InsurerID.clu_category
             end AS MIB_COU_CODE,
            NULL AS MIB_COU_DESCRIPTION,
            case
                when x.NAV_DA_ID <> '' and x.NAV_DA_ID is not null then 'NAV_DA_ID'
                when x.NAV_DA_ID = '' or x.NAV_DA_ID is null then 'NAV_INSURER_ID'
             end TypeofRecord,
            x.RN,
            v_created_on,
            v_updated_on
        from
            (
                SELECT
                    fv.NAV_ORG_ID,
                    fv.INSURER_ID,
                    fv.DA_ID,
                    ins.ORG_NAME INSURER_NAME,
                    fv.NAV_DA_ID,
                    da.ORG_NAME DA_NAME,
                    fv.POLICY_NBR,
                    fv.PPCC,
                    FV.VEHICLE_STATE,
                    fv.VEHICLE_INSTEP_CD,
                    fv.VEHICLE_REG_MARK,
                    fv.FOREIGN_REG_IND,
                    fv.ON_DATE,
                    fv.OFF_DATE,
                    fv.VEHICLE_TYPE,
                    fv.TRADE_PLATE_IND,
                    coalesce(NULLIF(TRIM(fv.PERMIT_DRIVERS),''), NULLIF(TRIM(pp.permit_drivers),'')) AS PERMIT_DRIVERS,
                    coalesce(NULLIF(TRIM(fv.CLASS_OF_USE), ''), NULLIF(TRIM(pp.CLASS_OF_USE), '')) AS CLASS_OF_USE,
                    ROW_NUMBER () OVER (PARTITION BY FV.POLICY_NBR, FV.VEHICLE_REG_MARK, FV.INSURER_ID, FV.DA_ID ORDER BY fv.VEH_CREATED_ON DESC) AS rn,
                    fv.created_on as v_created_on,
                    fv.updated_on as v_updated_on,
                    pp.policy_state,
                    fv.vehicle_state
                FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :fleet_vehicle_table) AS fv
                LEFT JOIN IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) AS ins ON fv.NAV_ORG_ID = ins.ORG_ID
                LEFT JOIN IDENTIFIER(:source_catalog || '.' || :combined_source_schema || '.' || :customer_organisation_table) AS da ON fv.NAV_DA_ID = da.ORG_ID
                inner join
                    (
                        SELECT
                            NAV_ORG_ID,
                            NAV_DA_ID,
                            POLICY_NBR,
                            PPCC,
                            EFF_DATE,
                            PERMIT_DRIVERS,
                            CLASS_OF_USE,
                            POLICY_STATE
                        FROM 
                            (
                                SELECT 
                                        *,
                                        /****/
                                        row_number() OVER (PARTITION BY POLICY_NBR, NAV_ORG_ID, NAV_DA_ID ORDER BY PPCC DESC) AS rn --get the latest policies
                                    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_table)
                                   WHERE 1=1 
                                     --AND POLICY_STATE = 'C' -- brings all the current policies    --  0001-VCC-defect fix - need all states
                                     -- filter for MID2 only - only need fleet policies here
                                     AND DATA_SOURCE_NAME = 'MID2'
                            ) sub
                        WHERE sub.rn = 1
                    ) PP ON pp.NAV_ORG_ID = fv.NAV_ORG_ID 
                                AND PP.POLICY_NBR = fv.POLICY_NBR 
                                AND pp.NAV_DA_ID = fv.NAV_DA_ID
                WHERE 1=1 
                --AND VEHICLE_STATE = 'C' --current on cover vehicles only  --  0001-VCC-defect fix - need all states
            ) x
        LEFT JOIN cte_ClassOFUseMapping AS CoU_InsurerID ON trim(CoU_InsurerID.clu_code) = trim(CLASS_OF_USE)
                    AND trim(cou_insurerid.org_id) = trim(NAV_ORG_ID)
        LEFT JOIN cte_ClassofUseMapping AS CoU_DAID on trim(cou_daid.clu_code) = trim(CLASS_OF_USE)
                    AND trim(cou_daid.org_id) = trim(NAV_DA_ID)
    ),

    cte_policyholder AS (
        SELECT *
        FROM 
            (
            SELECT
                    nav_org_id,
                    nav_da_id,
                    policy_nbr,
                    ppcc,
                    eff_date,
                    exp_date,
                    p_h_name,
                    p_h_dob,
                    postcode,
                    ph_state,
                    created_on,
                    updated_on,
                    --
                    ROW_NUMBER () OVER (PARTITION BY pph.nav_org_id, pph.policy_nbr ORDER BY pph.ppcc DESC) AS rn
                FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_holder_table) pph
            --WHERE ph_state = 'C' -- current policyholder only  -- 0001-VCC-defect fix - need all states
            )
        WHERE RN = 1 -- Latest current record only
    ),

    cte_policy AS (
        SELECT *
          FROM
          (
                SELECT *
                FROM 
                    (
                    SELECT
                            nav_org_id,
                            nav_da_id,
                            policy_nbr,
                            ppcc,
                            eff_date,
                            exp_date,
                            update_ty,  --  0001-VCC-defect fix - need all states
                            auto_renewal,
                            cancel_lapse_ind,
                            policy_state,
                            data_source_name,
                            created_on,
                            updated_on,
                            --
                            pol_create_time,
                            --
                            ROW_NUMBER () OVER (PARTITION BY pol.nav_org_id, pol.policy_nbr ORDER BY pol.ppcc DESC, pol.eff_date DESC) AS rn
                    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_table) pol
                    WHERE 1 = 1 
                      --and policy_state = 'C' -- current policies only  --  0001-VCC-defect fix - need all states
                      AND data_source_name = 'MID1' -- personal policies
                    )
                WHERE 1=1
                and RN = 1 -- Latest current record only  --  0001-VCC-defect fix - need all states
                UNION
                SELECT *
                FROM 
                    (
                    SELECT
                            nav_org_id,
                            nav_da_id,
                            policy_nbr,
                            ppcc,
                            eff_date,
                            exp_date,
                            update_ty,  --  0001-VCC-defect fix - need all states
                            auto_renewal,
                            cancel_lapse_ind,
                            policy_state,
                            data_source_name,
                            created_on,
                            updated_on,
                            --
                            pol_create_time,
                            --
                            ROW_NUMBER () OVER (PARTITION BY pol.nav_org_id, pol.policy_nbr ORDER BY pol.ppcc DESC, pol.eff_date DESC) AS rn
                    FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :policy_table) pol
                    WHERE 1=1 
                      --and policy_state = 'C' -- current policies only  --  0001-VCC-defect fix - need all states
                      AND data_source_name = 'MID2' -- fleet policies
                    )
                WHERE 1=1
                and RN = 1 -- Latest current record only  --  0001-VCC-defect fix - need all states
          )
    ),

    cte_personalnamedriver AS (
        SELECT *
        FROM 
            (
            SELECT 
                    nav_org_id,
                    nav_da_id,
                    policy_nbr,
                    ppcc,
                    eff_date,
                    exp_date,
                    vehicle_reg_mark,   --  0002-VCC-defect fix part 1
                    nm_dr_1_name,
                    nm_dr_1_excluded,
                    nm_dr_1_dob,
                    nm_dr_2_name,
                    nm_dr_2_excluded,
                    nm_dr_2_dob,
                    nm_dr_3_name,
                    nm_dr_3_excluded,
                    nm_dr_3_dob,
                    nm_dr_4_name,
                    nm_dr_4_excluded,
                    nm_dr_4_dob,
                    nm_dr_5_name,
                    nm_dr_5_excluded,
                    nm_dr_5_dob,
                    nm_dr_6_name,
                    nm_dr_6_excluded,
                    nm_dr_6_dob,
                    created_on as nd_created_on,
                    updated_on as nd_updated_on,
                    --
                    ROW_NUMBER () OVER (PARTITION BY pnd.nav_org_id, pnd.policy_nbr, pnd.vehicle_reg_mark ORDER BY pnd.ppcc DESC) AS rn
            FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :personal_named_driver_table) pnd
            --WHERE nd_state = 'C' -- current records only  -- 0001-VCC-defect fix - need all states
            )
        WHERE RN = 1 -- latest record only
    ),

    cte_fleetnamedriver AS (
        SELECT *
        FROM 
            (
            SELECT 
                    nav_org_id,
                    nav_da_id,
                    policy_nbr,
                    ppcc,
                    start_dt as eff_date,
                    end_date as exp_date,
                    vehicle_reg_mark,   --  0002-VCC-defect fix part 1
                    nm_dr_1_name,
                    nm_dr_1_excluded,
                    nm_dr_1_dob,
                    nm_dr_2_name,
                    nm_dr_2_excluded,
                    nm_dr_2_dob,
                    nm_dr_3_name,
                    nm_dr_3_excluded,
                    nm_dr_3_dob,
                    nm_dr_4_name,
                    nm_dr_4_excluded,
                    nm_dr_4_dob,
                    nm_dr_5_name,
                    nm_dr_5_excluded,
                    nm_dr_5_dob,
                    nm_dr_6_name,
                    nm_dr_6_excluded,
                    nm_dr_6_dob,
                    created_on as nd_created_on,
                    updated_on as nd_updated_on,
                    --
                    ROW_NUMBER () OVER (PARTITION BY pnd.nav_org_id, pnd.policy_nbr, pnd.vehicle_reg_mark ORDER BY pnd.ppcc DESC) AS rn
            FROM IDENTIFIER(:source_catalog || '.' || :source_schema || '.' || :fleet_named_driver_table) pnd
            --WHERE nd_state = 'C' -- current records only  -- 0001-VCC-defect fix - need all states
            )
        WHERE RN = 1 -- latest record only
    )
, cte_tpis_current_policies AS
(
        -- Pull together the policy, poicyholder, named drivers and vehicle data
        SELECT DISTINCT
            veh.type,
            upper(replace(veh.vehicle_reg_mark, ' ', '')) as vrm,
            veh.policy_nbr,
            veh.ppcc,
            COALESCE(veh.da_name, veh.insurer_name) AS insurer_name,
            veh.mib_cou_code as cou_code,
            cou_cat.cou_description as cou_description,
            veh.eff_date,
            veh.exp_date,
            veh.p_eff_date,  -- checking policy dates
            veh.p_exp_date,  -- checking policy dates
            veh.policy_state,  --  0001-VCC-defect fix - need all states
            veh.vehicle_state,  --  0001-VCC-defect fix - need all states
            veh.update_ty,  --  0001-VCC-defect fix - need all states
            veh.nav_org_id,
            veh.nav_da_id,
            veh.insurer_id,
            veh.vehicle_instep_cd,

            veh.foreign_reg_ind,
            -- Derive if COE covers taxi/phv use
            case
                when veh.mib_cou_code = '004' then 'Y'
                when veh.mib_cou_code = '005' then 'Y'
                when veh.mib_cou_code = '008' then 'Y'
                when veh.mib_cou_code = '009' then 'Y'
                else 'N'
            end usage_taxi_phv,
            -- Derive if COE covers goods use
            case
                when veh.mib_cou_code = '003' then 'Y'
                when veh.mib_cou_code = '005' then 'Y'
                when veh.mib_cou_code = '007' then 'Y'
                when veh.mib_cou_code = '009' then 'Y'
                else 'N'
            end usage_goods,
            -- Derive if COE covers commercial use
            case
                when veh.mib_cou_code = '002' then 'Y'
                when veh.mib_cou_code = '003' then 'Y'
                when veh.mib_cou_code = '004' then 'Y'
                when veh.mib_cou_code = '005' then 'Y'
                when veh.mib_cou_code = '006' then 'Y'
                when veh.mib_cou_code = '007' then 'Y'
                when veh.mib_cou_code = '008' then 'Y'
                when veh.mib_cou_code = '009' then 'Y'
                when veh.mib_cou_code = '010' then 'Y'
                when veh.mib_cou_code = '011' then 'Y'
                when veh.mib_cou_code = '012' then 'Y'
                when veh.mib_cou_code = '013' then 'Y'
                else 'N'
            end usage_commercial,
            --
            case 
                when coalesce(veh.auto_renewal, '') != '' then veh.auto_renewal
                else 'N'
                end as auto_renewal,
            case 
                when coalesce(veh.cancel_lapse_ind, '') != '' then veh.cancel_lapse_ind
                else 'N'
                end as cancel_lapse_ind,
            cast(veh.pol_create_time as date) as orig_eff_date,
            --
            ph_name,
            ph_dob,
            ph_postcode,
            --
            nm_dr_1_name,
            nm_dr_1_excluded,
            nm_dr_1_dob,
            nm_dr_2_name,
            nm_dr_2_excluded,
            nm_dr_2_dob,
            nm_dr_3_name,
            nm_dr_3_excluded,
            nm_dr_3_dob,
            nm_dr_4_name,
            nm_dr_4_excluded,
            nm_dr_4_dob,
            nm_dr_5_name,
            nm_dr_5_excluded,
            nm_dr_5_dob,
            nm_dr_6_name,
            nm_dr_6_excluded,
            nm_dr_6_dob,
            --
            v_created_on as created_on,
            v_updated_on as updated_on
        FROM 
        (
                SELECT 
                    pv.*,
                    pol.auto_renewal,
                    pol.cancel_lapse_ind,
                    pol.pol_create_time,
                    pol.eff_date as p_eff_date,  -- checking policy dates
                    pol.exp_date as p_exp_date,  -- checking policy dates
                    pol.created_on as p_created_on,
                    pol.updated_on as p_updated_on,
                    pol.update_ty,  --  0001-VCC-defect fix - need all states
                    ph.p_h_name as ph_name,
                    ph.p_h_dob as ph_dob,
                    ph.postcode as ph_postcode,
                    pnd.nm_dr_1_name,
                    pnd.nm_dr_1_excluded,
                    pnd.nm_dr_1_dob,
                    pnd.nm_dr_2_name,
                    pnd.nm_dr_2_excluded,
                    pnd.nm_dr_2_dob,
                    pnd.nm_dr_3_name,
                    pnd.nm_dr_3_excluded,
                    pnd.nm_dr_3_dob,
                    pnd.nm_dr_4_name,
                    pnd.nm_dr_4_excluded,
                    pnd.nm_dr_4_dob,
                    pnd.nm_dr_5_name,
                    pnd.nm_dr_5_excluded,
                    pnd.nm_dr_5_dob,
                    pnd.nm_dr_6_name,
                    pnd.nm_dr_6_excluded,
                    pnd.nm_dr_6_dob,
                    pnd.nd_created_on,
                    pnd.nd_updated_on
                FROM 
                    (
                    SELECT *
                        FROM cte_PersonalVehicles
                        WHERE rn = 1 -- latest details only
                    ) pv
                LEFT JOIN cte_personalnamedriver pnd on pnd.nav_org_id = pv.nav_org_id
                            and pnd.nav_da_id = pv.nav_da_id
                            and pnd.policy_nbr = pv.policy_nbr
                            and pnd.ppcc = pv.ppcc
                            and pnd.vehicle_reg_mark = pv.vehicle_reg_mark  --  0002-VCC-defect fix
                JOIN cte_policy pol ON pol.nav_org_id = pv.nav_org_id
                            and pol.nav_da_id = pv.nav_da_id
                            and pol.policy_nbr = pv.policy_nbr
                            and pol.ppcc = pv.ppcc
                            and pol.data_source_name = 'MID1' -- only match with MID1 policies (in case MID2 policy has same number)
                LEFT JOIN cte_policyholder ph on ph.nav_org_id = pv.nav_org_id
                            AND ph.nav_da_id = pv.nav_da_id
                            AND ph.policy_nbr = pv.policy_nbr
                            AND ph.ppcc = pv.ppcc
            UNION
                SELECT 
                    fv.*,
                    pol.auto_renewal,
                    pol.cancel_lapse_ind,
                    pol.pol_create_time,
                    pol.eff_date as p_eff_date,  -- checking policy dates
                    pol.exp_date as p_exp_date,  -- checking policy dates
                    pol.created_on as p_created_on,
                    pol.updated_on as p_updated_on,
                    pol.update_ty,  --  0001-VCC-defect fix - need all states
                    ph.p_h_name as ph_name,
                    ph.p_h_dob as ph_dob,
                    ph.postcode as ph_postcode,
                    fnd.nm_dr_1_name,
                    fnd.nm_dr_1_excluded,
                    fnd.nm_dr_1_dob,
                    fnd.nm_dr_2_name,
                    fnd.nm_dr_2_excluded,
                    fnd.nm_dr_2_dob,
                    fnd.nm_dr_3_name,
                    fnd.nm_dr_3_excluded,
                    fnd.nm_dr_3_dob,
                    fnd.nm_dr_4_name,
                    fnd.nm_dr_4_excluded,
                    fnd.nm_dr_4_dob,
                    fnd.nm_dr_5_name,
                    fnd.nm_dr_5_excluded,
                    fnd.nm_dr_5_dob,
                    fnd.nm_dr_6_name,
                    fnd.nm_dr_6_excluded,
                    fnd.nm_dr_6_dob,
                    fnd.nd_created_on,
                    fnd.nd_updated_on
                FROM 
                    (
                        SELECT *
                        FROM cte_FleetVehicles
                        WHERE rn = 1 -- latest details only
                    ) fv
                LEFT JOIN cte_fleetnamedriver fnd on fnd.nav_org_id = fv.nav_org_id
                            AND fnd.nav_da_id = fv.nav_da_id
                            AND fnd.policy_nbr = fv.policy_nbr
                            and fnd.vehicle_reg_mark = fv.vehicle_reg_mark  --  0002-VCC-defect fix part 1
                            -- AND fnd.eff_date <= fv.eff_date     
                JOIN cte_policy pol ON pol.nav_org_id = fv.nav_org_id
                            AND pol.nav_da_id = fv.nav_da_id
                            AND pol.policy_nbr = fv.policy_nbr
                            and pol.data_source_name = 'MID2' -- only match with MID2 policies (in case MID1 policy has same number)
                            -- AND pol.eff_date <= fv.eff_date
                LEFT JOIN cte_policyholder ph on ph.nav_org_id = fv.nav_org_id
                            AND ph.nav_da_id = fv.nav_da_id
                            AND ph.policy_nbr = fv.policy_nbr
                            -- AND ph.eff_date <= fv.eff_date
        ) veh
        LEFT JOIN cte_cou_category cou_cat ON cou_cat.cou_code = veh.mib_cou_code
)
SELECT *
FROM cte_tpis_current_policies
WHERE (
        CAST(:watermark_value AS TIMESTAMP) IS NULL
        OR created_on > CAST(:watermark_value AS TIMESTAMP)
        OR updated_on > CAST(:watermark_value AS TIMESTAMP)
      )
  AND policy_state != 'F'
  AND vehicle_state != 'F';
