with vehicles as (
    select 'P' as source,
           rank() over (partition by veh.nav_org_id, veh.nav_da_id, veh.policy_nbr order by veh.eff_date desc) as rnk,
           veh.nav_org_id,
           veh.nav_da_id,
           veh.insurer_id,
           veh.policy_nbr,
           veh.ppcc,
           veh.vehicle_reg_mark,
           veh.eff_date,
           veh.exp_date,
           veh.class_of_use,
           veh.created_on
           --,veh.vehicle_state
    from nav_mipd.policiespersonalvehicle veh
    union
    select 'F' as source,
           rank() over (partition by veh.nav_org_id, veh.nav_da_id, veh.policy_nbr order by veh.on_date desc) as rnk,
           veh.nav_org_id,
           veh.nav_da_id,
           veh.insurer_id,
           veh.policy_nbr,
           veh.ppcc,
           veh.vehicle_reg_mark,
           veh.on_date as eff_date,
           veh.off_date as exp_date,
           coalesce(veh.class_of_use, pol.class_of_use) as class_of_use,
           veh.created_on
           --,veh.vehicle_state
    from nav_mipd.policiesfleetvehicle veh
    join nav_mipd.policiespolicy pol
      on pol.policy_nbr = veh.policy_nbr
      and pol.nav_org_id = veh.nav_org_id
      and pol.nav_da_id = veh.nav_da_id
      and pol.eff_date <= veh.on_date
),
extract_data as (
    select distinct
        replace(veh.vehicle_reg_mark, ' ', '') as vrm,
        'Y' as insurance,
        veh.policy_nbr,
        veh.ppcc,
        lcc.clu_category as cou_code,
        cou.description as cou_description,
        veh.eff_date,
        veh.exp_date,
        veh.source as type,
        veh.insurer_id as insurer,
        case
          when veh.class_of_use in ('004', '005', '008', '009') then 'Y'
          else 'N'
        end as usage_taxi_phv,
        case
          when veh.class_of_use in ('003', '005', '007', '009') then 'Y'
          else 'N'
        end as usage_goods,
        case
          when veh.class_of_use in ('002','003','004','005', '006', '007', '008', '009', '010', '011', '012', '013') then 'Y'
          else 'N'
        end as usage_business,
        ph.p_h_name as policyholder_name,
        case when veh.source = 'P' then pnd.nm_dr_1_name else fnd.nm_dr_1_name end as named_driver_1,
        case when veh.source = 'P' then pnd.nm_dr_2_name else fnd.nm_dr_2_name end as named_driver_2,
        case when veh.source = 'P' then pnd.nm_dr_3_name else fnd.nm_dr_3_name end as named_driver_3,
        case when veh.source = 'P' then pnd.nm_dr_4_name else fnd.nm_dr_4_name end as named_driver_4,
        case when veh.source = 'P' then pnd.nm_dr_5_name else fnd.nm_dr_5_name end as named_driver_5,
        case when veh.source = 'P' then pnd.nm_dr_6_name else fnd.nm_dr_6_name end as named_driver_6,
        veh.created_on
    from vehicles veh
    -- get class_of_use
    left join nav_mipd.lookupclucategory lcc on lcc.clu_category = lpad(cast(veh.class_of_use as string), 3, '0') -- convert number to zero padded string
    left join nav_mipd.lookup_class_of_use cou on cou.clu_category = lcc.CLU_CODE
    -- get policy holder
    left join nav_mipd.policy_holder ph
           on ph.policy_nbr = veh.policy_nbr
          and ph.nav_org_id = veh.nav_org_id
          and ph.nav_da_id = veh.nav_da_id
          and ph.eff_date = veh.eff_date
          and ph.exp_date = veh.exp_date
    -- get named_drivers
    left join nav_mipd.personal_named_driver pnd
           on pnd.policy_nbr = veh.policy_nbr
          and pnd.vehicle_reg_mark = veh.vehicle_reg_mark
          and pnd.nav_org_id = veh.nav_org_id
          and pnd.nav_da_id = veh.nav_da_id
          and pnd.eff_date = veh.eff_date
          and pnd.exp_date = veh.exp_date
          and pnd.ppcc = veh.ppcc
    left join nav_mipd.fleet_named_driver fnd
           on fnd.policy_nbr = veh.policy_nbr
          and fnd.vehicle_reg_mark = veh.vehicle_reg_mark
          and fnd.nav_org_id = veh.nav_org_id
          and fnd.nav_da_id = veh.nav_da_id
          and fnd.start_date <= veh.eff_date
          and fnd.ppcc = veh.ppcc
    where veh.rnk = 1
      --and veh.vehicle_state = 'C' -- for prototype assume all vehicles are current (i.e 'C')
)
select *
from extract_data
where
{{INCREMENTAL_FILTER}}
order by policy_nbr;
