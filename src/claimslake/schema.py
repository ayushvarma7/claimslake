"""File contracts shared by the generator and the pipeline."""

INSTITUTIONAL = [
    "BENE_ID", "CLM_ID", "CLM_LINE_NUM", "CLM_VERSION", "CLM_FREQ_CD", "CLM_STATUS",
    "CLM_FROM_DT", "CLM_THRU_DT", "CLM_ADMSN_DT", "NCH_BENE_DSCHRG_DT", "NCH_WKLY_PROC_DT",
    "PRVDR_NUM", "PRNCPAL_DGNS_CD", "CLM_PMT_AMT", "CLM_TOT_CHRG_AMT", "REV_CNTR", "HCPCS_CD",
    "REV_CNTR_TOT_CHRG_AMT",
]
PDE = [
    "PDE_ID", "BENE_ID", "SRVC_DT", "PD_DT", "PRSCRBR_ID", "PROD_SRVC_ID", "QTY_DSPNSD_NUM",
    "DAYS_SUPLY_NUM", "PTNT_PAY_AMT", "CVRD_D_PLAN_PD_AMT", "NCVRD_PLAN_PD_AMT",
    "TOT_RX_CST_AMT",
]
MONTHS = [f"{m:02d}" for m in range(1, 13)]
BENEFICIARY = [
    "BENE_ID", "BENE_ENROLLMT_REF_YR", "STATE_CODE", "COUNTY_CD", "ZIP_CD", "BENE_BIRTH_DT",
    "BENE_DEATH_DT", "SEX_IDENT_CD", "BENE_RACE_CD",
    *[f"MDCR_ENTLMT_BUYIN_IND_{m}" for m in MONTHS],
    *[f"PTD_CNTRCT_ID_{m}" for m in MONTHS],
    *[f"PTD_PBP_ID_{m}" for m in MONTHS],
]
SOURCES = {"inpatient": INSTITUTIONAL, "outpatient": INSTITUTIONAL, "pde": PDE}
DATE_FORMAT = "%d-%b-%Y"
HISTORY_WEEK = "2021-12-27"  # folder for the one-off history load (all processing before 2022)
