# Databricks notebook source
# MAGIC %pip install azure-cosmos aiohttp

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

logging.basicConfig(level=logging.INFO)
logging.getLogger("azure.cosmos._cosmos_http_logging_policy").setLevel(logging.WARNING)
logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(logging.WARNING)
LOGGER = logging.getLogger("delta_load_reconciliation_historical")

RUN_ID = str(uuid4())
PIPELINE_NAME = "navigate-to-cosmos-data-publisher"
AUDIT_LANE = "delta_ingestion_reconciliation"

SOURCE_WATERMARK_TEXT = "2026-11-20T07:10:07.586+00:00"
SOURCE_WATERMARK = datetime.fromisoformat(SOURCE_WATERMARK_TEXT)

UPLOAD_AUDIT_TABLE = "prod_bronze.tpi_landing.insurance_cosmos_upload_audit"
UPLOAD_FAILURE_TABLE = "prod_bronze.tpi_landing.insurance_cosmos_upload_failures"

COSMOS_ENDPOINT = "https://tpi-prod-cosdb.documents.azure.com:443/"
COSMOS_DATABASE = "tpi-service-db"
COSMOS_CONTAINER = "tpi-latest-vehicle-policies"
COSMOS_SECRET_SCOPE = "tpi-prod-cosmos"
COSMOS_SECRET_KEY = "tpi-prod-cosdb-key"
COSMOS_CONNECTION_STRING = dbutils.secrets.get(
    scope=COSMOS_SECRET_SCOPE,
    key=COSMOS_SECRET_KEY,
)

COSMOS_WRITE_PARTITIONS = 3
COSMOS_MAX_CONCURRENCY = 3
COSMOS_OPERATION_BUFFER = 12
COSMOS_RETRY_TOTAL = 9
FAILURE_THRESHOLD_PERCENT = 2

# COMMAND ----------

def latest_target_watermark() -> datetime:
    rows = spark.sql(
        f"""
        SELECT target_watermark
        FROM {UPLOAD_AUDIT_TABLE}
        WHERE target_watermark IS NOT NULL
        ORDER BY created_on DESC
        LIMIT 1
        """
    ).collect()
    if not rows:
        raise RuntimeError(
            f"No target_watermark was found in {UPLOAD_AUDIT_TABLE}"
        )
    return rows[0]["target_watermark"]


TARGET_WATERMARK = latest_target_watermark()
LOGGER.info(
    "Reconciliation watermarks source=%s target=%s",
    SOURCE_WATERMARK,
    TARGET_WATERMARK,
)

# COMMAND ----------

# Extract missing policies from Navigate using the fixed reconciliation window.
source_query = """
WITH
    -- Subset of VRMs to be extracted from the MID data (reconcilation with TPI data)
    requested_vrms AS (
        SELECT DISTINCT
            upper(replace(TRIM(vrm), ' ', '')) as vrm,
            policy_nbr
        FROM prod_bronze.tpi_landing.missing_ids_20261130_v3
        WHERE vrm IS NOT NULL
            AND policy_nbr IS NOT NULL
    ),

    cte_cou_category AS (
        SELECT 
            clu_category as cou_code,
            description as cou_description
        FROM prod_bronze.nav_mipd.lookupclucategory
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
        FROM prod_bronze.nav_mipd.lookupclassofuse lup
        LEFT JOIN (
                SELECT DISTINCT
                    co.SUPPLIER_ID mid_org_unit_id,
                    co.ORG_ID,
                    co.org_name
                from prod_bronze.nav_combined.customerorganisation co
                union all
                select 
                    nif.insurer_id,
                    nif.org_id,
                    nif.org_name
                from prod_bronze.nav_mipd.lookupnavinsfamily nif
                left join prod_bronze.nav_combined.customerorganisation org on nif.ORG_ID = org.ORG_ID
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
        FROM prod_bronze.nav_mipd.lookupclassofuse lup
        LEFT JOIN (
            SELECT
                corg.MID_org_unit_id,
                corg.ORG_ID,
                co.org_name,
                corg.rel_type
            FROM prod_bronze.nav_combined.customerorgrelation corg
            LEFT JOIN prod_bronze.nav_combined.customerorganisation co ON co.org_id = corg.org_id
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
        FROM prod_bronze.nav_mipd.policiespersonalvehicle pv
        LEFT SEMI JOIN requested_vrms r -- only extract the requested VRMs
            ON upper(replace(pv.vehicle_reg_mark, ' ', '')) = r.vrm
                AND pv.POLICY_NBR = r.policy_nbr
        JOIN prod_bronze.nav_mipd.policiespolicy pp ON pp.NAV_ORG_ID = pv.NAV_ORG_ID 
                    AND pp.NAV_DA_ID = pv.NAV_DA_ID 
                    AND pp.POLICY_NBR = pv.POLICY_NBR 
                    AND pp.PPCC = pv.PPCC
                    AND pp.DATA_SOURCE_NAME = 'MID1' -- only personal policies needed here
                -- AND pp.policy_state = 'C' -- only interested in current policies  --  0001-VCC-defect fix - need all states
        LEFT JOIN prod_bronze.nav_combined.customerorganisation ins ON pv.NAV_ORG_ID = ins.ORG_ID
        LEFT JOIN prod_bronze.nav_combined.customerorganisation da ON pv.NAV_DA_ID = da.ORG_ID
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
                FROM prod_bronze.nav_mipd.policiesfleetvehicle AS fv
                LEFT SEMI JOIN requested_vrms r -- only extract the requested VRMs
                    ON upper(replace(fv.vehicle_reg_mark, ' ', '')) = r.vrm
                        AND fv.POLICY_NBR = r.policy_nbr
                LEFT JOIN prod_bronze.nav_combined.customerorganisation AS ins ON fv.NAV_ORG_ID = ins.ORG_ID
                LEFT JOIN prod_bronze.nav_combined.customerorganisation AS da ON fv.NAV_DA_ID = da.ORG_ID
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
                                    FROM prod_bronze.nav_mipd.policiespolicy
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
                FROM prod_bronze.nav_mipd.policiespolicyholder pph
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
                    FROM prod_bronze.nav_mipd.policiespolicy pol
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
                    FROM prod_bronze.nav_mipd.policiespolicy pol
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
            FROM prod_bronze.nav_mipd.policiespersonalnamedriver pnd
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
            FROM prod_bronze.nav_mipd.policiesfleetnamedriver pnd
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
"""

query_arg = {"watermark_value": SOURCE_WATERMARK}
nav_df = (
    spark.sql(source_query, args=query_arg)
    .persist(StorageLevel.MEMORY_AND_DISK)
)

display(nav_df.limit(10))
extracted_count = nav_df.count()
print(f"Extracted Navigate records: {extracted_count}")

# COMMAND ----------

# Preserve the reconciliation validation and all requested counts.
missing_policies_df = (
    spark.sql(
        "SELECT * FROM prod_bronze.tpi_landing.missing_ids_20261130_v3"
    )
    .persist(StorageLevel.MEMORY_AND_DISK)
)

display(missing_policies_df)
missing_count = missing_policies_df.count()
print(f"Requested missing records: {missing_count}")

missing_keys_df = (
    missing_policies_df
    .withColumn(
        "_vrm_key",
        F.upper(
            F.regexp_replace(
                F.col("vrm").cast("string"),
                " ",
                "",
            )
        ),
    )
    .withColumn(
        "_policy_nbr_key",
        F.col("policy_nbr").cast("string"),
    )
    .dropDuplicates(["_vrm_key", "_policy_nbr_key"])
)

extracted_counts_df = (
    nav_df
    .select(
        F.upper(
            F.regexp_replace(
                F.col("vrm").cast("string"),
                " ",
                "",
            )
        ).alias("_vrm_key"),
        F.col("policy_nbr").cast("string").alias("_policy_nbr_key"),
    )
    .groupBy("_vrm_key", "_policy_nbr_key")
    .agg(F.count("*").alias("extracted_record_count"))
)

requested_validation_df = (
    missing_keys_df
    .join(
        extracted_counts_df,
        on=["_vrm_key", "_policy_nbr_key"],
        how="left",
    )
    .withColumn(
        "extracted_record_count",
        F.coalesce(F.col("extracted_record_count"), F.lit(0)),
    )
    .withColumn(
        "status",
        F.when(
            F.col("extracted_record_count") > 0,
            F.lit("FOUND"),
        ).otherwise(F.lit("MISSING")),
    )
    .drop("_vrm_key", "_policy_nbr_key")
)

display(requested_validation_df)

status_counts_df = (
    requested_validation_df
    .groupBy("status")
    .count()
    .orderBy("status")
)
display(status_counts_df)

print("Validation status counts:")
status_counts_df.show(truncate=False)

# COMMAND ----------

def build_cosmos_documents(
    candidate_rows: Any,
    *,
    dataset_version: datetime,
) -> Any:
    """Build the local Cosmos document contract for distributed upload."""
    cosmos_illegal_id_characters = r"[/\?#\x00-\x1F\x7F]"
    api_date_format = "yyyy-MM-dd"
    source_compact_date_format = "yyyyMMdd"

    def sanitize_id_part(column_name: str):
        return F.regexp_replace(
            F.col(column_name).cast("string"),
            cosmos_illegal_id_characters,
            "-",
        )

    sanitized_vrm = sanitize_id_part("vrm")
    sanitized_policy_nbr = sanitize_id_part("policy_nbr")
    cosmos_document_id = F.concat_ws(
        "-",
        sanitized_vrm,
        sanitized_policy_nbr,
    )

    def policyholder_dob_format(column_name: str):
        return F.date_format(
            F.expr(
                f"try_to_date(CAST(`{column_name}` AS STRING), "
                f"'{source_compact_date_format}')"
            ),
            api_date_format,
        )

    def named_driver(index: int):
        return F.struct(
            F.col(f"nm_dr_{index}_name").alias("name"),
            F.date_format(
                F.col(f"nm_dr_{index}_dob"),
                api_date_format,
            ).alias("dob"),
            F.col(f"nm_dr_{index}_excluded").alias("excluded"),
        )

    document = F.struct(
        cosmos_document_id.alias("id"),
        F.col("vrm"),
        "policy_nbr",
        F.lit(dataset_version.isoformat()).alias("datasetVersion"),
        F.struct(
            "vrm",
            "policy_nbr",
            "ppcc",
            "cou_code",
            "cou_description",
            F.date_format("eff_date", api_date_format).alias("eff_date"),
            F.date_format("exp_date", api_date_format).alias("exp_date"),
            "type",
            F.col("insurer_name").alias("insurer"),
            "auto_renewal",
            "cancel_lapse_ind",
            F.date_format("orig_eff_date", api_date_format).alias("orig_eff_date"),
            "usage_taxi_phv",
            "usage_goods",
            "usage_commercial",
            F.struct(
                F.col("ph_name").alias("name"),
                policyholder_dob_format("ph_dob").alias("dob"),
                F.col("ph_postcode").alias("postcode"),
            ).alias("policyholder"),
            F.struct(
                *[
                    named_driver(index).alias(f"named_driver_{index}")
                    for index in range(1, 7)
                ]
            ).alias("named_drivers"),
            F.col("created_on").alias("create_date"),
            F.col("updated_on").alias("update_date"),
            F.date_format(
                F.current_timestamp(),
                "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
            ).alias("upload_date"),
        ).alias("payload"),
    )

    source_watermark = F.greatest(
        F.col("created_on"),
        F.coalesce(F.col("updated_on"), F.col("created_on")),
    )

    return candidate_rows.select(
        F.to_json(
            document,
            options={"ignoreNullFields": "false"},
        ).alias("document_json"),
        source_watermark.alias("source_watermark"),
    )


dataset_version = datetime.now(timezone.utc)
documents_df = build_cosmos_documents(
    candidate_rows=nav_df,
    dataset_version=dataset_version,
)
display(documents_df.limit(10))

# COMMAND ----------

# Distributed Cosmos writer, equivalent to the historical ingestion approach.
COSMOS_METRIC_SCHEMA = """
    attempted long,
    succeeded long,
    failed long,
    request_charge double,
    duration_ms long,
    max_source_watermark timestamp,
    failure_payload string
"""


def _failure_record(
    document: dict[str, Any],
    document_json: str,
    error_message: str,
) -> dict[str, Any]:
    return {
        "run_id": RUN_ID,
        "document_id": str(document.get("id")),
        "vrm": document.get("vrm"),
        "document_json": document_json,
        "error_message": error_message,
        "status": "PENDING",
        "created_on": datetime.now(timezone.utc).isoformat(),
    }


async def _upload_partition(
    batches: Any,
) -> list[dict[str, Any]]:
    from azure.cosmos.aio import CosmosClient

    semaphore = asyncio.Semaphore(COSMOS_MAX_CONCURRENCY)
    results: list[dict[str, Any]] = []

    async def upload_one(
        container: Any,
        document: dict[str, Any],
        document_json: str,
    ):
        request_charge = 0.0

        def response_hook(headers: dict[str, str], _result: object) -> None:
            nonlocal request_charge
            request_charge = float(headers.get("x-ms-request-charge", 0.0))

        try:
            async with semaphore:
                await container.upsert_item(
                    document,
                    response_hook=response_hook,
                )
            return True, request_charge, None
        except Exception as exc:
            return (
                False,
                request_charge,
                _failure_record(
                    document,
                    document_json,
                    f"{type(exc).__name__}: {exc}",
                ),
            )

    async with CosmosClient(
        COSMOS_ENDPOINT,
        credential=COSMOS_CONNECTION_STRING,
        retry_total=COSMOS_RETRY_TOTAL,
    ) as client:
        container = client.get_database_client(COSMOS_DATABASE).get_container_client(
            COSMOS_CONTAINER
        )

        for batch in batches:
            started = time.perf_counter()
            documents = []
            for document_json in batch["document_json"].tolist():
                documents.append(
                    (
                        json.loads(document_json),
                        document_json,
                    )
                )

            succeeded = 0
            failed = 0
            request_charge = 0.0
            failures = []
            operation_buffer = max(COSMOS_OPERATION_BUFFER, COSMOS_MAX_CONCURRENCY)
            for offset in range(0, len(documents), operation_buffer):
                pending = documents[offset : offset + operation_buffer]
                upload_results = await asyncio.gather(
                    *(
                        upload_one(container, document, document_json)
                        for document, document_json in pending
                    )
                )
                for success, charge, failure in upload_results:
                    request_charge += charge
                    if success:
                        succeeded += 1
                    else:
                        failed += 1
                        if failure is not None:
                            failures.append(failure)

            max_source_watermark = batch["source_watermark"].max()
            if hasattr(max_source_watermark, "to_pydatetime"):
                max_source_watermark = max_source_watermark.to_pydatetime()
            if max_source_watermark is None or str(max_source_watermark) == "NaT":
                max_source_watermark = None

            results.append(
                {
                    "attempted": len(documents),
                    "succeeded": succeeded,
                    "failed": failed,
                    "request_charge": request_charge,
                    "duration_ms": int((time.perf_counter() - started) * 1000),
                    "max_source_watermark": max_source_watermark,
                    "failure_payload": (
                        json.dumps(failures, ensure_ascii=False)
                        if failures
                        else None
                    ),
                }
            )

    return results


def _partition_uploader(iterator: Any):
    import pandas as pd

    for metrics in asyncio.run(_upload_partition(iterator)):
        yield pd.DataFrame([metrics])


# COMMAND ----------

def distributed_cosmos_write(documents: Any) -> dict[str, Any]:
    from pyspark.sql import functions as spark_functions

    rows = (
        documents
        .repartition(COSMOS_WRITE_PARTITIONS)
        .mapInPandas(
            _partition_uploader,
            schema=COSMOS_METRIC_SCHEMA,
        )
        .agg(
            spark_functions.coalesce(
                spark_functions.sum("attempted"),
                spark_functions.lit(0),
            ).alias("attempted"),
            spark_functions.coalesce(
                spark_functions.sum("succeeded"),
                spark_functions.lit(0),
            ).alias("succeeded"),
            spark_functions.coalesce(
                spark_functions.sum("failed"),
                spark_functions.lit(0),
            ).alias("failed"),
            spark_functions.coalesce(
                spark_functions.sum("request_charge"),
                spark_functions.lit(0.0),
            ).alias("request_charge"),
            spark_functions.coalesce(
                spark_functions.sum("duration_ms"),
                spark_functions.lit(0),
            ).alias("duration_ms"),
            spark_functions.max("max_source_watermark").alias(
                "max_source_watermark"
            ),
            spark_functions.collect_list("failure_payload").alias(
                "failure_payloads"
            ),
        )
        .collect()
    )

    row = rows[0]
    failure_records = []
    for payload in row["failure_payloads"] or []:
        if payload:
            failure_records.extend(json.loads(payload))

    return {
        "attempted": int(row["attempted"]),
        "succeeded": int(row["succeeded"]),
        "failed": int(row["failed"]),
        "request_charge": float(row["request_charge"]),
        "duration_ms": int(row["duration_ms"]),
        "max_source_watermark": row["max_source_watermark"],
        "failures": failure_records,
    }

# COMMAND ----------

def ensure_failure_table() -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {UPLOAD_FAILURE_TABLE} (
            run_id STRING NOT NULL,
            document_id STRING NOT NULL,
            vrm STRING,
            document_json STRING NOT NULL,
            error_message STRING NOT NULL,
            status STRING NOT NULL,
            created_on TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def record_individual_failures(failures: list[dict[str, Any]]) -> None:
    if not failures:
        return

    rows = [
        (
            failure["run_id"],
            failure["document_id"],
            failure["vrm"],
            failure["document_json"],
            failure["error_message"],
            failure["status"],
            datetime.fromisoformat(failure["created_on"]),
        )
        for failure in failures
    ]
    schema = StructType(
        [
            StructField("run_id", StringType(), nullable=False),
            StructField("document_id", StringType(), nullable=False),
            StructField("vrm", StringType(), nullable=True),
            StructField("document_json", StringType(), nullable=False),
            StructField("error_message", StringType(), nullable=False),
            StructField("status", StringType(), nullable=False),
            StructField("created_on", TimestampType(), nullable=False),
        ]
    )
    spark.createDataFrame(rows, schema=schema).write.mode("append").saveAsTable(
        UPLOAD_FAILURE_TABLE
    )


def write_upload_audit(
    metrics: dict[str, Any],
    *,
    status: str,
    error_message: str | None = None,
) -> None:
    spark.sql(
        f"""
        INSERT INTO {UPLOAD_AUDIT_TABLE} (
            run_id,
            pipeline_name,
            lane,
            status,
            source_watermark,
            target_watermark,
            attempted_rows,
            succeeded_rows,
            failed_rows,
            request_charge,
            upload_duration_ms,
            error_message,
            created_on
        )
        VALUES (
            :run_id,
            :pipeline_name,
            :lane,
            :status,
            :source_watermark,
            :target_watermark,
            :attempted_rows,
            :succeeded_rows,
            :failed_rows,
            :request_charge,
            :upload_duration_ms,
            :error_message,
            current_timestamp()
        )
        """,
        args={
            "run_id": RUN_ID,
            "pipeline_name": PIPELINE_NAME,
            "lane": AUDIT_LANE,
            "status": status,
            "source_watermark": SOURCE_WATERMARK,
            "target_watermark": TARGET_WATERMARK,
            "attempted_rows": int(metrics["attempted"]),
            "succeeded_rows": int(metrics["succeeded"]),
            "failed_rows": int(metrics["failed"]),
            "request_charge": float(metrics["request_charge"]),
            "upload_duration_ms": int(metrics["duration_ms"]),
            "error_message": error_message,
        },
    )


def _exceeds_failure_threshold(metrics: dict[str, Any]) -> bool:
    return (
        metrics["attempted"] > 0
        and metrics["failed"] * 100 > metrics["attempted"] * FAILURE_THRESHOLD_PERCENT
    )


def _failure_audit_message(failures: list[dict[str, Any]]) -> str:
    return (
        f"Individual failures: table={UPLOAD_FAILURE_TABLE}; "
        f"run_id={RUN_ID}; count={len(failures)}"
    )

# COMMAND ----------

ensure_failure_table()

stage = "distributed_cosmos_upload"
try:
    upload_metrics = distributed_cosmos_write(documents_df)
except Exception as exc:
    failed_metrics = {
        "attempted": 0,
        "succeeded": 0,
        "failed": 0,
        "request_charge": 0.0,
        "duration_ms": 0,
    }
    write_upload_audit(
        failed_metrics,
        status="FAILED",
        error_message=f"stage={stage}; {type(exc).__name__}: {exc}",
    )
    raise

LOGGER.info("Distributed upload metrics: %s", upload_metrics)
failures = upload_metrics["failures"]

if failures:
    record_individual_failures(failures)
    failure_message = _failure_audit_message(failures)
    if _exceeds_failure_threshold(upload_metrics):
        write_upload_audit(
            upload_metrics,
            status="FAILED_PENDING_RECOVERY",
            error_message=failure_message,
        )
        raise RuntimeError(
            "Cosmos upload failed above the 2% threshold: "
            f"{upload_metrics['failed']} of {upload_metrics['attempted']} documents"
        )

    write_upload_audit(
        upload_metrics,
        status="SUCCEEDED_WITH_FAILURES",
        error_message=failure_message,
    )
    print(
        "Distributed Cosmos upload completed within the 2% failure threshold; "
        f"individual failures recorded: {len(failures)}"
    )
elif upload_metrics["attempted"] == 0:
    write_upload_audit(
        upload_metrics,
        status="NO_DATA",
        error_message="No records met the reconciliation extraction criteria.",
    )
    print("No records were uploaded; the watermark was not modified.")
else:
    write_upload_audit(
        upload_metrics,
        status="SUCCEEDED",
    )
    print(
        "Distributed Cosmos upload succeeded; the watermark was intentionally "
        "not modified."
    )

