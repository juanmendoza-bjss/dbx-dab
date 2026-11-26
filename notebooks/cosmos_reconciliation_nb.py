# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "azure-cosmos",
#   "aiohttp",
# ]
# ///
# MAGIC %pip install azure-cosmos aiohttp

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

from datetime import datetime, timezone
from uuid import uuid4

PIPELINE_NAME = "navigate-to-cosmos-data-publisher"
WATERMARK_TABLE = "prod_bronze.tpi_landing.insurance_publish_watermark"
UPLOAD_AUDIT_TABLE = "prod_bronze.tpi_landing.insurance_cosmos_upload_audit"
RESULT_TABLE = "prod_bronze.tpi_landing.cosmos_reconciliation_results"
RUN_ID = str(uuid4())

# Extract the latest watermark value from the watermark table

def get_watermark_value() -> datetime | None:
    # watermark_store_df = spark.sql(
    #     f"""
    #     SELECT watermark_value
    #     FROM {WATERMARK_TABLE}
    #     WHERE pipeline_name = :pipeline_name
    #     ORDER BY created_on DESC
    #     LIMIT 1
    #     """,
    #     args={"pipeline_name": PIPELINE_NAME},
    # ).collect()

    # return watermark_store_df[0]["watermark_value"] if watermark_store_df else None
    return None

watermark_value = get_watermark_value()
print(watermark_value)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark import StorageLevel

# Extract Navigate data for the given watermark value

source_query = """
WITH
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
        JOIN prod_bronze.nav_mipd.policiespolicy pp ON pp.NAV_ORG_ID = pv.NAV_ORG_ID 
                    AND pp.NAV_DA_ID = pv.NAV_DA_ID 
                    AND pp.POLICY_NBR = pv.POLICY_NBR 
                    AND pp.PPCC = pv.PPCC
                    AND pp.DATA_SOURCE_NAME = 'MID1' -- only personal policies needed here
                    AND pp.policy_state = 'C' -- only interested in current policies 
        LEFT JOIN prod_bronze.nav_combined.customerorganisation ins ON pv.NAV_ORG_ID = ins.ORG_ID
        LEFT JOIN prod_bronze.nav_combined.customerorganisation da ON pv.NAV_DA_ID = da.ORG_ID
        LEFT JOIN cte_ClassOFUseMapping CoU_InsurerID ON TRIM(CoU_InsurerID.clu_code) = TRIM(pv.CLASS_OF_USE)
                    AND TRIM(CoU_InsurerID.org_id) = TRIM(pv.NAV_ORG_ID)
        LEFT JOIN cte_ClassOFUseMapping CoU_DAID ON TRIM(CoU_DAID.clu_code) = TRIM(pv.CLASS_OF_USE)
                    AND TRIM(CoU_DAID.org_id) = TRIM(pv.NAV_DA_ID)
       WHERE 1=1 
         AND pv.VEHICLE_STATE = 'C' -- Current policies only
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
                                   WHERE POLICY_STATE = 'C' -- brings all the current policies -- Get all states
                                    -- filter for MID2 only - only need fleet policies here
                                    AND DATA_SOURCE_NAME = 'MID2'
                            ) sub
                        WHERE sub.rn = 1
                    ) PP ON pp.NAV_ORG_ID = fv.NAV_ORG_ID 
                                AND PP.POLICY_NBR = fv.POLICY_NBR 
                                AND pp.NAV_DA_ID = fv.NAV_DA_ID
                WHERE VEHICLE_STATE = 'C' --current on cover vehicles only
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
            WHERE ph_state = 'C' -- current policyholder only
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
                            auto_renewal,
                            cancel_lapse_ind,
                            policy_state,
                            data_source_name,
                            created_on,
                            updated_on,
                            --
                            pol_create_time,
                            --
                            ROW_NUMBER () OVER (PARTITION BY pol.nav_org_id, pol.policy_nbr ORDER BY pol.ppcc DESC) AS rn
                    FROM prod_bronze.nav_mipd.policiespolicy pol
                    WHERE policy_state = 'C' -- current policies only
                    AND data_source_name = 'MID1' -- personal policies
                    )
                WHERE 1=1
                and RN = 1 -- Latest current record only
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
                            auto_renewal,
                            cancel_lapse_ind,
                            policy_state,
                            data_source_name,
                            created_on,
                            updated_on,
                            --
                            pol_create_time,
                            --
                            ROW_NUMBER () OVER (PARTITION BY pol.nav_org_id, pol.policy_nbr ORDER BY pol.ppcc DESC) AS rn
                    FROM prod_bronze.nav_mipd.policiespolicy pol
                    WHERE policy_state = 'C' -- current policies only
                    AND data_source_name = 'MID2' -- fleet policies
                    )
                WHERE 1=1
                and RN = 1 -- Latest current record only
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
                    ROW_NUMBER () OVER (PARTITION BY pnd.nav_org_id, pnd.policy_nbr ORDER BY pnd.ppcc DESC) AS rn
            FROM prod_bronze.nav_mipd.policiespersonalnamedriver pnd
            WHERE nd_state = 'C' -- current records only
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
                    ROW_NUMBER () OVER (PARTITION BY pnd.nav_org_id, pnd.policy_nbr ORDER BY pnd.ppcc DESC) AS rn
            FROM prod_bronze.nav_mipd.policiesfleetnamedriver pnd
            WHERE nd_state = 'C' -- current records only
            )
        WHERE RN = 1 -- latest record only
    )
, cte_tpis_current_policies AS
(
        -- Pull together the policy, poicyholder, named drivers and vehicle data
        SELECT DISTINCT
            veh.type,
            veh.vehicle_reg_mark as vrm,
            veh.policy_nbr,
            veh.ppcc,
            COALESCE(veh.da_name, veh.insurer_name) AS insurer_name,
            veh.mib_cou_code as cou_code,
            cou_cat.cou_description as cou_description,
            veh.eff_date,
            veh.exp_date,
            veh.p_eff_date,  -- checking policy dates
            veh.p_exp_date,  -- checking policy dates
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
                JOIN cte_policy pol ON pol.nav_org_id = pv.nav_org_id
                            and pol.nav_da_id = pv.nav_da_id
                            and pol.policy_nbr = pv.policy_nbr
                            and pol.ppcc = pv.ppcc
                            and pol.data_source_name = 'MID1'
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
                            -- AND fnd.eff_date <= fv.eff_date     
                JOIN cte_policy pol ON pol.nav_org_id = fv.nav_org_id
                            AND pol.nav_da_id = fv.nav_da_id
                            AND pol.policy_nbr = fv.policy_nbr
                            AND pol.data_source_name = 'MID2'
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
WHERE CAST(:watermark_value AS TIMESTAMP) IS NULL
    OR created_on > CAST(:watermark_value AS TIMESTAMP)
    OR updated_on > CAST(:watermark_value AS TIMESTAMP);
"""

query_arg = {
    "watermark_value": watermark_value 
}
nav_df = (
    spark.sql(source_query, args=query_arg)
    .persist(StorageLevel.MEMORY_AND_DISK)
)

# source_df.limit(10).show(truncate=False)
display(nav_df.limit(10))
nav_df.count()


# COMMAND ----------

# Generate a hash for each Navigate record to compare with the missing Cosmos hashes

sanitazed_policy_nbr = F.regexp_replace(
    F.col("policy_nbr").cast("string"),
    r"[/\?#]",
    "-",
)
nav_w_hash_df = (
    nav_df
    .withColumn(
        "historical_document_id",
        F.concat_ws("-", F.col("vrm").cast("string"), sanitazed_policy_nbr),
    )
    .withColumn("hash_id", F.md5(F.col("historical_document_id")))
)

# COMMAND ----------

missing_nav_records_hash_df = (
    spark
    .table("prod_bronze.tpi_landing.histload_20261124_notloaded")
    .select(F.trim(F.col("hash_id").cast("string")).alias("hash_id"))
    .where(F.col("hash_id").isNotNull())
)

# display(missing_nav_records_hash_df)
print("Missing %s records in CosmosDB to reconcile" % missing_nav_records_hash_df.count())
missing_nav_records_hash_df.count()

# COMMAND ----------

# Matched Cosmos missing hashes to Navigate records

matched_hash_df = nav_w_hash_df.join(
    F.broadcast(missing_nav_records_hash_df),
    on="hash_id",
    how="inner",
)

# display(matched_hash_df)

match_counts = matched_hash_df.groupBy("hash_id").count().withColumnRenamed(
    "count", "hash_match_count"
)

display(match_counts)

print(
    "Matched %s source rows to %s missing hashes"
    % (matched_hash_df.count(), missing_nav_records_hash_df.count())
)

# COMMAND ----------

# Missing Cosmos documents that are found in Navigate

identified_matched_hash_df = (
    matched_hash_df.join(match_counts, on="hash_id", how="left")
    .withColumn(
        "document_status",
        F.when(F.col("hash_match_count") == 1, "IDENTIFIED")
        .otherwise("DUPLICATE_HASH"),
    )
    .withColumn("error_message", F.lit(None).cast("string"))
    .withColumn("error_status_code", F.lit(None).cast("long"))
    .withColumn("error_sub_status", F.lit(None).cast("long"))
    .withColumn("error_activity_id", F.lit(None).cast("string"))
    .withColumn("error_recorded_on", F.lit(None).cast("timestamp"))
    .select(
        "hash_id",
        F.col("historical_document_id").alias("document_id"),
        "document_status",
        "error_message",
        "error_status_code",
        "error_sub_status",
        "error_activity_id",
        "error_recorded_on",
    )
)

identified_matched_hash_df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(
    "prod_bronze.tpi_landing.notloaded_docs_in_nav"
)

display(identified_matched_hash_df)



# COMMAND ----------

# DBTITLE 1,Cell 8
grouped_identified_matched_hash_df = (
    identified_matched_hash_df
    .select("document_status")
    .groupBy("document_status")
    .count()
)

display(grouped_identified_matched_hash_df)

# COMMAND ----------

found_hashes_df = matched_hash_df.select("hash_id")
not_found_hashes_df = (
    missing_nav_records_hash_df.join(found_hashes_df, on="hash_id", how="left_anti")
    .withColumn("document_id", F.lit(None).cast("string"))
    .withColumn("vrm", F.lit(None).cast("string"))
    .withColumn("policy_nbr", F.lit(None).cast("string"))
    .withColumn("type", F.lit(None).cast("string"))
    .withColumn("created_on", F.lit(None).cast("timestamp"))
    .withColumn("updated_on", F.lit(None).cast("timestamp"))
    .withColumn("document_status", F.lit("NOT_FOUND_IN_SOURCE"))
    .withColumn("error_message", F.lit(None).cast("string"))
    .withColumn("error_status_code", F.lit(None).cast("long"))
    .withColumn("error_sub_status", F.lit(None).cast("long"))
    .withColumn("error_activity_id", F.lit(None).cast("string"))
    .withColumn("error_recorded_on", F.lit(None).cast("timestamp"))
    .select(
        "hash_id",
        "document_id",
        "document_status",
        "error_message",
        "error_status_code",
        "error_sub_status",
        "error_activity_id",
        "error_recorded_on",
    )
)

not_found_hashes_df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(
    "prod_bronze.tpi_landing.not_found_hashes_in_nav"
)

display(not_found_hashes_df)

print(
    "Identified %s source rows, %s missing hashes not found in source"
    % (identified_matched_hash_df.count(), not_found_hashes_df.count())
)

# COMMAND ----------

result_rows = (
    identified_matched_hash_df.unionByName(not_found_hashes_df)
    .withColumn("processed_on", F.current_timestamp())
)

display(result_rows)

result_rows.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    RESULT_TABLE
)

# COMMAND ----------

# Stage 2: transform and upload the uniquely identified historical documents.
# The watermark is intentionally not advanced in this stage.

import asyncio
import json
import time
from typing import Any

from azure.cosmos.exceptions import CosmosHttpResponseError
from azure.cosmos.aio import CosmosClient

COSMOS_ENDPOINT = "https://tpi-prod-cosdb.documents.azure.com:443/"
COSMOS_DATABASE = "tpi-service-db"
COSMOS_CONTAINER = "tpi-latest-vehicle-policies"
# COSMOS_SERVICE_CREDENTIAL_NAME = (
#     "mib-prod-cgi-svc-unity-catalog-access-connector-creds"
# )
COSMOS_SECRET_SCOPE = "tpi-prod-cosmos"
COSMOS_SECRET_KEY = "tpi-prod-cosdb-key"
COSMOS_CONNECTION_STRING = dbutils.secrets.get(
    scope=COSMOS_SECRET_SCOPE,
    key=COSMOS_SECRET_KEY,
)

COSMOS_MAX_CONCURRENCY = 8
COSMOS_BATCH_SIZE = 250
COSMOS_RETRY_TOTAL = 9
FORCED_NEXT_WATERMARK_TEXT = "2026-11-20T09:31:55.803+00:00"
FORCED_NEXT_WATERMARK = datetime.fromisoformat(FORCED_NEXT_WATERMARK_TEXT)

# Keep False while validating the transformed documents. Set to True to write to Cosmos.
RUN_COSMOS_UPLOAD = False

# The historical hash was created with the original VRM. Only the Cosmos document_id
# uses the sanitized VRM. The VRM stored in the payload remains the source value.
COSMOS_ILLEGAL_ID_CHARACTERS = r"[/\\?#\x00-\x1F\x7F]"
COSMOS_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSxxx"
API_DATE_FORMAT = "yyyy-MM-dd"
SOURCE_COMPACT_DATE_FORMAT = "yyyyMMdd"


def sanitize_id_part(column_name: str):
    return F.regexp_replace(
        F.col(column_name).cast("string"),
        COSMOS_ILLEGAL_ID_CHARACTERS,
        "-",
    )


def source_api_date(column_name: str):
    return F.date_format(
        F.expr(
            f"try_to_date(CAST(`{column_name}` AS STRING), "
            f"'{SOURCE_COMPACT_DATE_FORMAT}')"
        ),
        API_DATE_FORMAT,
    )


def named_driver(index: int):
    return F.struct(
        F.col(f"nm_dr_{index}_name").alias("name"),
        source_api_date(f"nm_dr_{index}_dob").alias("dob"),
        F.col(f"nm_dr_{index}_excluded").alias("excluded"),
    )


identified_hashes_df = (
    identified_matched_hash_df
    .where(F.col("document_status") == "IDENTIFIED")
    .select("hash_id")
)

identified_source_df = nav_w_hash_df.join(
    F.broadcast(identified_hashes_df),
    on="hash_id",
    how="inner",
)

identified_source_count = identified_source_df.count()
print(f"Identified historical source records selected for Cosmos: {identified_source_count}")

# COMMAND ----------

# Build the historical Cosmos document contract locally in this notebook.
sanitized_vrm = sanitize_id_part("vrm")
sanitized_policy_nbr = sanitize_id_part("policy_nbr")
cosmos_document_id = F.concat_ws(
    "-",
    sanitized_vrm,
    sanitized_policy_nbr,
)

dataset_version = datetime.now(timezone.utc).isoformat()

cosmos_document = F.struct(
    cosmos_document_id.alias("id"),
    F.col("vrm"),
    F.col("policy_nbr"),
    F.lit(dataset_version).alias("datasetVersion"),
    F.struct(
        F.col("vrm"),
        F.col("policy_nbr"),
        F.col("ppcc"),
        F.col("cou_code"),
        F.col("cou_description"),
        F.date_format("eff_date", API_DATE_FORMAT).alias("eff_date"),
        F.date_format("exp_date", API_DATE_FORMAT).alias("exp_date"),
        F.col("type"),
        F.col("insurer_name").alias("insurer"),
        F.col("auto_renewal"),
        F.col("cancel_lapse_ind"),
        F.date_format("orig_eff_date", API_DATE_FORMAT).alias("orig_eff_date"),
        F.col("usage_taxi_phv"),
        F.col("usage_goods"),
        F.col("usage_commercial"),
        F.struct(
            F.col("ph_name").alias("name"),
            source_api_date("ph_dob").alias("dob"),
            F.col("ph_postcode").alias("postcode"),
        ).alias("policyholder"),
        F.struct(
            *[
                named_driver(index).alias(f"named_driver_{index}")
                for index in range(1, 7)
            ]
        ).alias("named_drivers"),
        F.date_format("created_on", COSMOS_TIMESTAMP_FORMAT).alias("create_date"),
        F.date_format("updated_on", COSMOS_TIMESTAMP_FORMAT).alias("update_date"),
        F.date_format(
            F.current_timestamp(),
            COSMOS_TIMESTAMP_FORMAT,
        ).alias("upload_date"),
    ).alias("payload"),
)

documents_df = (
    identified_source_df.select(
        "hash_id",
        cosmos_document_id.alias("document_id"),
        F.to_json(
            cosmos_document,
            options={"ignoreNullFields": "false"},
        ).alias("document_json"),
    )
    .persist(StorageLevel.MEMORY_AND_DISK)
)

display(
    documents_df.select(
        "hash_id",
        "document_id",
        "document_json",
    ).limit(10)
)

# COMMAND ----------

# Notebook-local equivalent of the driver-side writer used by the hourly run.
async def _upload_documents(document_iterator):

    # credential = dbutils.credentials.getServiceCredentialsProvider(
    #     COSMOS_SERVICE_CREDENTIAL_NAME
    # )
    semaphore = asyncio.Semaphore(COSMOS_MAX_CONCURRENCY)
    started = time.perf_counter()
    batch = []
    batch_metrics = []

    async def upload_one(container, item):
        document = item["document"]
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
            return {
                "succeeded": 1,
                "failed": 0,
                "request_charge": request_charge,
                "failure": None,
            }
        except CosmosHttpResponseError as exc:
            return {
                "succeeded": 0,
                "failed": 1,
                "request_charge": request_charge,
                "failure": {
                    "document_id": str(document.get("id")),
                    "vrm": document.get("vrm"),
                    "status_code": getattr(exc, "status_code", None),
                    "sub_status": getattr(exc, "sub_status", None),
                    "activity_id": getattr(exc, "activity_id", None),
                    "error_message": str(exc),
                    "error_recorded_on": datetime.now(timezone.utc),
                },
            }
        except Exception as exc:
            return {
                "succeeded": 0,
                "failed": 1,
                "request_charge": request_charge,
                "failure": {
                    "document_id": str(document.get("id")),
                    "vrm": document.get("vrm"),
                    "status_code": None,
                    "sub_status": None,
                    "activity_id": None,
                    "error_message": f"{type(exc).__name__}: {exc}",
                    "error_recorded_on": datetime.now(timezone.utc),
                },
            }

    async def flush(container, pending):
        results = await asyncio.gather(
            *(upload_one(container, item) for item in pending)
        )
        failures = [
            item["failure"]
            for item in results
            if item["failure"] is not None
        ]
        return {
            "attempted": len(results),
            "succeeded": sum(item["succeeded"] for item in results),
            "failed": sum(item["failed"] for item in results),
            "request_charge": sum(item["request_charge"] for item in results),
            "failures": failures,
        }

    async with CosmosClient(
        COSMOS_ENDPOINT,
        # credential=credential,
        COSMOS_CONNECTION_STRING,
        retry_total=COSMOS_RETRY_TOTAL,
    ) as client:
        container = client.get_database_client(COSMOS_DATABASE).get_container_client(
            COSMOS_CONTAINER
        )

        for row in document_iterator:
            batch.append(
                {
                    "document": json.loads(row["document_json"]),
                }
            )

            if len(batch) >= COSMOS_BATCH_SIZE:
                batch_metrics.append(await flush(container, batch))
                batch.clear()

        if batch:
            batch_metrics.append(await flush(container, batch))

    failures = [
        failure
        for item in batch_metrics
        for failure in item["failures"]
    ]
    return {
        "attempted": sum(item["attempted"] for item in batch_metrics),
        "succeeded": sum(item["succeeded"] for item in batch_metrics),
        "failed": sum(item["failed"] for item in batch_metrics),
        "request_charge": sum(item["request_charge"] for item in batch_metrics),
        "duration_ms": int((time.perf_counter() - started) * 1000),
        "failures": failures,
        # This is deliberately independent of documents_df. The control-table
        # persistence step below commits it only after a complete upload.
        "watermark_to_commit": FORCED_NEXT_WATERMARK,
    }

# COMMAND ----------

def update_reconciliation_results(failures: list[dict[str, Any]]) -> None:
    from pyspark.sql.types import (
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    failure_schema = StructType(
        [
            StructField("document_id", StringType(), nullable=False),
            StructField("upload_error_message", StringType(), nullable=True),
            StructField("upload_error_status_code", LongType(), nullable=True),
            StructField("upload_error_sub_status", LongType(), nullable=True),
            StructField("upload_error_activity_id", StringType(), nullable=True),
            StructField("upload_error_recorded_on", TimestampType(), nullable=True),
        ]
    )
    failure_rows = [
        (
            str(failure["document_id"]),
            failure.get("error_message"),
            failure.get("status_code"),
            failure.get("sub_status"),
            failure.get("activity_id"),
            failure.get("error_recorded_on"),
        )
        for failure in failures
    ]
    failure_details_df = spark.createDataFrame(
        failure_rows,
        schema=failure_schema,
    )

    upload_status_df = (
        documents_df.select("hash_id", "document_id")
        .join(failure_details_df, on="document_id", how="left")
        .withColumn(
            "upload_status",
            F.when(
                F.col("upload_error_message").isNotNull(),
                F.lit("UPLOAD_FAILED"),
            ).otherwise(F.lit("UPLOADED")),
        )
    )

    existing_results_df = spark.table(RESULT_TABLE)
    updated_results_df = (
        existing_results_df.join(
            upload_status_df,
            on=["hash_id", "document_id"],
            how="left",
        )
        .withColumn(
            "document_status",
            F.coalesce(F.col("upload_status"), F.col("document_status")),
        )
        .withColumn(
            "error_message",
            F.coalesce(F.col("upload_error_message"), F.col("error_message")),
        )
        .withColumn(
            "error_status_code",
            F.coalesce(
                F.col("upload_error_status_code"),
                F.col("error_status_code"),
            ),
        )
        .withColumn(
            "error_sub_status",
            F.coalesce(
                F.col("upload_error_sub_status"),
                F.col("error_sub_status"),
            ),
        )
        .withColumn(
            "error_activity_id",
            F.coalesce(
                F.col("upload_error_activity_id"),
                F.col("error_activity_id"),
            ),
        )
        .withColumn(
            "error_recorded_on",
            F.coalesce(
                F.col("upload_error_recorded_on"),
                F.col("error_recorded_on"),
            ),
        )
        .drop(
            "upload_status",
            "upload_error_message",
            "upload_error_status_code",
            "upload_error_sub_status",
            "upload_error_activity_id",
            "upload_error_recorded_on",
        )
    )

    updated_results_df.write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(RESULT_TABLE)


def write_upload_audit(
    metrics: dict[str, Any],
    *,
    status: str,
    error_message: str | None = None,
) -> None:
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("run_id", StringType(), nullable=False),
            StructField("pipeline_name", StringType(), nullable=False),
            StructField("lane", StringType(), nullable=False),
            StructField("status", StringType(), nullable=False),
            StructField("source_watermark", TimestampType(), nullable=True),
            StructField("target_watermark", TimestampType(), nullable=True),
            StructField("attempted_rows", LongType(), nullable=False),
            StructField("succeeded_rows", LongType(), nullable=False),
            StructField("failed_rows", LongType(), nullable=False),
            StructField("request_charge", DoubleType(), nullable=False),
            StructField("upload_duration_ms", LongType(), nullable=False),
            StructField("error_message", StringType(), nullable=True),
            StructField("created_on", TimestampType(), nullable=False),
        ]
    )
    row = [
        (
            RUN_ID,
            PIPELINE_NAME,
            "historical reconciliation",
            status,
            watermark_value,
            metrics["watermark_to_commit"],
            int(metrics["attempted"]),
            int(metrics["succeeded"]),
            int(metrics["failed"]),
            float(metrics["request_charge"]),
            int(metrics["duration_ms"]),
            error_message,
            datetime.now(timezone.utc),
        )
    ]
    spark.createDataFrame(row, schema=schema).write.mode("append").saveAsTable(
        UPLOAD_AUDIT_TABLE
    )


def _utc_naive(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def commit_watermark() -> None:
    current_rows = spark.sql(
        f"""
        SELECT watermark_value
        FROM {WATERMARK_TABLE}
        WHERE pipeline_name = :pipeline_name
        ORDER BY created_on DESC
        LIMIT 1
        """,
        args={"pipeline_name": PIPELINE_NAME},
    ).collect()
    current_value = current_rows[0]["watermark_value"] if current_rows else None

    if _utc_naive(current_value) != _utc_naive(watermark_value):
        raise RuntimeError(
            "Watermark changed during reconciliation. The new watermark was not written."
        )

    if (
        current_value is not None
        and _utc_naive(FORCED_NEXT_WATERMARK) < _utc_naive(current_value)
    ):
        raise RuntimeError("The forced watermark would move the checkpoint backwards.")

    spark.sql(
        f"""
        INSERT INTO {WATERMARK_TABLE} (
            pipeline_name,
            watermark_value,
            created_on,
            run_id,
            previous_watermark_value
        )
        VALUES (
            :pipeline_name,
            CAST(:watermark_value AS TIMESTAMP),
            current_timestamp(),
            :run_id,
            :previous_watermark_value
        )
        """,
        args={
            "pipeline_name": PIPELINE_NAME,
            "watermark_value": FORCED_NEXT_WATERMARK_TEXT,
            "run_id": RUN_ID,
            "previous_watermark_value": watermark_value,
        },
    )


# COMMAND ----------

RUN_COSMOS_UPLOAD = True

# COMMAND ----------

# Stage 2 execution and control-table persistence.
if RUN_COSMOS_UPLOAD:
    try:
        upload_metrics = await _upload_documents(  # noqa: F704
            documents_df.toLocalIterator(prefetchPartitions=False)
        )
    except Exception as exc:
        failed_metrics = {
            "attempted": 0,
            "succeeded": 0,
            "failed": 0,
            "request_charge": 0.0,
            "duration_ms": 0,
            "watermark_to_commit": FORCED_NEXT_WATERMARK,
        }
        write_upload_audit(
            failed_metrics,
            status="FAILED",
            error_message=f"stage=upload_cosmos; {type(exc).__name__}: {exc}",
        )
        raise

    print(
        {
            key: upload_metrics[key]
            for key in (
                "attempted",
                "succeeded",
                "failed",
                "request_charge",
                "duration_ms",
                "watermark_to_commit",
            )
        }
    )

    failures = upload_metrics["failures"]
    update_reconciliation_results(failures)

    if failures:
        error_message = (
            f"{len(failures)} document-level failure(s); "
            "watermark was not advanced."
        )
        write_upload_audit(
            upload_metrics,
            status="FAILED",
            error_message=error_message,
        )
        print(
            json.dumps(
                failures,
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        )
        raise RuntimeError(error_message)

    if upload_metrics["attempted"] == 0:
        write_upload_audit(
            upload_metrics,
            status="NO_DATA",
            error_message="No identified documents were available for upload.",
        )
        print("No documents were uploaded; the watermark was not advanced.")
    else:
        try:
            commit_watermark()
        except Exception as exc:
            write_upload_audit(
                upload_metrics,
                status="FAILED",
                error_message=(
                    f"stage=commit_watermark; {type(exc).__name__}: {exc}"
                ),
            )
            raise
        write_upload_audit(
            upload_metrics,
            status="SUCCEEDED",
            error_message=None,
        )
        print(
            # "Cosmos upload succeeded and the forced watermark was committed: "
            "Cosmos upload succeeded; watermark was intentionally not advanced:"
            f"{FORCED_NEXT_WATERMARK_TEXT}"
        )

else:
    print(
        "Cosmos upload skipped. Set RUN_COSMOS_UPLOAD = True to execute stage 2 "
        "and persist the control-table results."
    )