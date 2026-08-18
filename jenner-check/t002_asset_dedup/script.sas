/* Adapted from Muniware.sas (LPAU/GitTest) - the AUC-code dedup step that runs
   right after the Oracle PROC SQL pull ("Basic_&SingleMunc"). The original
   PROC SQL block connects to a live Oracle path (ASSET_P.MA.GOV.AB.CA) with
   hardcoded credentials, so it can't run standalone; here Basic_49 is built
   from a small inline DATALINES block with the same 19 columns the original
   SELECT list names (municipality_name .. secondary_actual_use_desc). The
   downstream PROC SORT + dedup DATA step below is copied unmodified: sort by
   municipal_roll_nbr/ASMNT_ROLL_DATE, keep only the last row per roll number
   (by-group dedup on asmnt_roll_type_code IN ('ANN','RANN') duplicates), drop
   asmnt_eff_date, and delete any row that is entirely missing. */

%let SingleMunc = 49;

data Basic_&SingleMunc;
    length municipality_name $40 municipality_code $4 asmnt_roll_type_code $4
           ap_identifier $12 UM $10 actual_use_group_code $4
           predom_actual_use_code $4 predom_actual_use_desc $40
           secondary_actual_use_code $4 secondary_actual_use_desc $40;
    infile datalines dlm='|' dsd missover;
    input municipality_name $
          municipality_code $
          assessment_year
          asmnt_roll_type_code $
          ap_identifier $
          municipal_roll_nbr
          total_land_asmnt
          total_improvement_asmnt
          total_farmland_asmnt
          total_ap_asmnt
          ASMNT_ROLL_DATE :mmddyy10.
          asmnt_eff_date :mmddyy10.
          property_size
          UM $
          actual_use_group_code $
          predom_actual_use_code $
          predom_actual_use_desc $
          secondary_actual_use_code $
          secondary_actual_use_desc $
          ;
    format ASMNT_ROLL_DATE asmnt_eff_date mmddyy10.;
datalines;
Camrose|0049|2016|ANN|AP10001|700101|150000|170000|0|320000|01/15/2016|01/10/2016|0.25|AC|RES|R1|Single Family Dwelling|R1S|Single Family Dwelling
Camrose|0049|2016|RANN|AP10001|700101|150000|170000|0|320000|06/30/2016|06/20/2016|0.25|AC|RES|R1|Single Family Dwelling|R1S|Single Family Dwelling
Camrose|0049|2016|ANN|AP10002|700102|0|0|410000|410000|01/15/2016|01/10/2016|65.50|AC|AGR|A1|Cultivated Farmland|A1S|Cultivated Farmland
Camrose|0049|2016|ANN|AP10003|700103|0|275000|0|275000|01/15/2016|01/10/2016|1.10|AC|COM|C1|Retail Plaza|C1S|Retail Plaza
Camrose|0049|2016|ANN|AP10004|700104|175000|0|0|175000|01/15/2016|01/10/2016|0.30|AC|RES|R1|Single Family Dwelling|R1S|Single Family Dwelling
Camrose|0049|2016|RANN|AP10004|700104|175000|0|0|175000|09/01/2016|08/25/2016|0.30|AC|RES|R1|Single Family Dwelling|R1S|Single Family Dwelling
Camrose|0049|2016|ANN|AP10005|700105|0|0|285000|285000|01/15/2016|01/10/2016|80.00|AC|AGR|A1|Cultivated Farmland|A1S|Cultivated Farmland
;
run;

proc sort data = Basic_&SingleMunc ;
	by municipal_roll_nbr ASMNT_ROLL_DATE;
run;
data Asset_&SingleMunc;
	set Basic_&SingleMunc;
	by municipal_roll_nbr ASMNT_ROLL_DATE;
	if last.municipal_roll_nbr;
	drop asmnt_eff_date;
	if missing(coalesceC(of _character_)) and missing(coalesce(of _numeric_)) then delete;
run;

proc print data=Asset_&SingleMunc noobs;
    var municipal_roll_nbr ap_identifier asmnt_roll_type_code ASMNT_ROLL_DATE
        predom_actual_use_desc total_ap_asmnt;
    title "Camrose Asset dedup (last roll-history row per municipal_roll_nbr) - synthetic sample";
run;
