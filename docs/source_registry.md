# Source Registry

## NLDC Daily PSP (Grid-India)

| Field | Value |
|---|---|
| Publisher | Grid Controller of India Ltd (Grid-India), National Load Despatch Centre |
| Report name | Daily Power Supply Position Report |
| Priority | 1 (primary) |
| Granularity | Daily; one file per data day |
| Format | XLS (2023+), PDF (before 2023) |
| Listing API | `POST https://webapi.grid-india.in/api/v1/file` |
| Listing payload | `{"_source":"GRDW","_type":"DAILY_PSP_REPORT","_fileDate":"2026-27","_month":"00"}` |
| CDN base | `https://webcdn.grid-india.in` |
| Data lag | Median 10.6 h after day end; P90 36.7 h; 76.8% online by noon next day |
| Licence | No open licence stated. Committed samples for reproducibility only. |
| Known issues | Random filename suffixes; listing has pointed multiple dates to one file; header drift across years |

## WRLDC Daily PSP

| Field | Value |
|---|---|
| Publisher | Western Regional Load Despatch Centre (Grid-India) |
| Region | Western Region (IN-MH, IN-GJ, IN-MP, IN-RJ, IN-CG, IN-GA) |
| Priority | 2 (cross-check for Maharashtra) |
| Portal | `https://wrldc.in/content/2_1_DataDashboard.aspx` |
| Format | PDF (verify on Day 1) |
| Requirement column | Possibly present — verify on Day 1 |
| Licence | Government publication; no explicit open licence. |

## NRLDC Daily PSP

| Field | Value |
|---|---|
| Publisher | Northern Regional Load Despatch Centre (Grid-India) |
| Region | Northern Region (IN-PB, IN-HR, IN-UP, IN-UK, IN-HP, IN-JK, IN-DL, IN-RJ) |
| Priority | 2 (cross-check for Punjab) |
| Portal | `https://nrldc.in` |
| Format | PDF (verify on Day 1) |
| Requirement column | Unverified |
| Licence | Government publication; no explicit open licence. |

## SRLDC Daily PSP

| Field | Value |
|---|---|
| Publisher | Southern Regional Load Despatch Centre (Grid-India) |
| Region | Southern Region (IN-KL, IN-KA, IN-TN, IN-AP, IN-TS, IN-PY) |
| Priority | 2 (cross-check for Kerala) |
| Portal | `https://dailyreport.srldc.in/REPORTINGUI-UAT/` |
| Format | PDF (verify on Day 1) |
| Requirement column | Unverified |
| Licence | Government publication; no explicit open licence. |
| **Access warning** | IP whitelisting implemented per SRPC 243rd OCC (October 2026). Public automated access is at risk. Manual download may be required. |
