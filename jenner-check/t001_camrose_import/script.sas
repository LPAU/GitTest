/* Adapted from Muniware.sas (LPAU/GitTest) - the Camrose/Serenic master-file
   import step. Original reads a hardcoded C:\_LOCALdata\...\Muniware\&file1..xlsx
   path via INFILE; here the same INFORMAT / FORMAT / INPUT layout (unchanged)
   reads a small synthetic inline data block instead, so the step runs
   standalone with no external file. The Oracle libname/PROC SQL block and the
   duplicate PROC IMPORT on the same xlsx path were dropped since neither can
   run without the municipality's live Oracle connection or the source
   workbook. */

options validvarname = v7;

data WORK.camrose_49;
    %let _EFIERR_ = 0; /* set the ERROR detection macro variable */
    infile datalines dlm=',' dsd missover;
       informat MunicipalityCode $4.;
       informat MunicipalName $50. ;
       informat AsmtYear 4. ;
	   informat RollNumber 20.;
	   informat Undeclared 5.;
	   informat Public 5.;
	   informat Separate 5.;
       informat AsseName $40. ;
       informat Address1 $40. ;
       informat Address2 $40. ;
       informat Address3 $40. ;
	   informat City $40. ;
       informat Prov $5. ;
	   informat PostalCode $7. ;
       informat Country $10. ;
	   informat Lot $10. ;
       informat BLK $10. ;
       informat Plan $10. ;
	   informat QuadPortion $10. ;
	   informat QS $5.;
	   informat SEC 5.;
       informat TWP 5.;
	   informat RGE 5.;
	   informat MER 5.;
	   informat AreaCode $5.;
	   informat Zoning $60. ;
	   informat Suite $6.;
	   informat StreetNumber $10.;
	   informat StreetName $40.;
	   informat ParcelSize 6.2 ;
	   informat NewAsmntCode 10. ;
	   informat NewAsmntValue 15.;
       informat Residential comma15.;
	   informat NonResidential comma15.;
	   informat TotalME comma15.;
	   informat TotalFarmland comma15.;
	   informat TotalLinear comma15.;
	   informat TotalTaxable comma15.;
	   informat TotalGIL comma15.;
	   informat TotalExempt comma5.;
	   informat LiabilityCode $5.;
	   informat PropClass 5.;
       format MunicipalityCode $4. ;
       format MunicipalName $50. ;
       format AsmtYear 4.;
	   format RollNumber 20.;
	   format Undeclared 5.;
	   format Public 5.;
	   format Separate 5.;
       format AsseName $40. ;
	   format Address1 $40. ;
       format Address2 $40. ;
       format Address3 $40. ;
	   format City $40. ;
       format Prov $5. ;
	   format PostalCode $7. ;
       format Country $10. ;
       format Lot $10. ;
       format BLK $10. ;
	   format Plan $10. ;
	   format QuadPortion $10. ;
	   format QS $5.;
	   format SEC 5.;
       format TWP 5.;
	   format RGE 5.;
	   format MER 5.;
	   format AreaCode $5.;
	   format Zoning $60. ;
	   format Suite $6.;
	   format StreetNumber $10.;
	   format StreetName $40.;
	   format ParcelSize 6.2 ;
	   format NewAsmntCode 10. ;
	   format NewAsmntValue 15.;
	   format Residential comma15.;
	   format NonResidential comma15.;
	   format TotalME comma15.;
	   format TotalFarmland comma15.;
	   format TotalLinear comma15.;
	   format TotalTaxable comma15.;
	   format TotalGIL comma15.;
	   format TotalExempt comma5.;
	   format LiabilityCode $5.;
	   format PropClass 5.;
       input
              MunicipalityCode $
              MunicipalName $
              AsmtYear
			  RollNumber
			  Undeclared
			  Public
			  Separate
              AsseName $
              Address1 $
              Address2 $
              Address3 $
			  City $
              Prov $
			  PostalCode $
              Country $
			  Lot $
              BLK $
              Plan $
			  QuadPortion $
	          QS
	          SEC
              TWP
	          RGE
		      MER
              AreaCode $
		     Zoning $
		     Suite $
		     StreetNumber $
		     StreetName $
	         ParcelSize
		     NewAsmntCode
		     NewAsmntValue
			 Residential
	         NonResidential
	         TotalME
	         TotalFarmland
		     TotalLinear
		     TotalTaxable
	         TotalGIL
	         TotalExempt
	         LiabilityCode $
	         PropClass
             ;
			 _infile_=compress(_infile_,"'");
    if _ERROR_ then call symputx('_EFIERR_',1);  /* set ERROR detection macro variable */
	if missing(coalesceC(of _character_)) and missing(coalesce(of _numeric_)) then delete;
datalines;
0049,Camrose,2016,100001,0,1,0,Smith Residence,123 Main St,,,Camrose,AB,T4V1A1,Canada,12,4,7,A1,SW,12,45,23,4,049,RESIDENTIAL,,123,Main St,0.25,101,150000.00,150000.00,0.00,150000.00,0.00,0.00,150000.00,0.00,0.00,L1,100
0049,Camrose,2016,100002,0,0,0,Jones Farm,456 County Rd,,,Camrose,AB,T4V1A2,Canada,7,2,3,B2,SW,12,45,23,4,049,AGRICULTURAL,,456,County Rd,65.50,102,410000.00,0.00,0.00,0.00,410000.00,0.00,410000.00,0.00,0.00,L2,200
0049,Camrose,2016,100003,0,1,0,Lee Commercial Plaza,789 Industrial Ave,,,Camrose,AB,T4V1A3,Canada,3,1,15,C3,SW,12,45,23,4,049,COMMERCIAL,,789,Industrial Ave,1.10,103,275000.00,0.00,275000.00,275000.00,0.00,0.00,275000.00,0.00,0.00,L3,300
0049,Camrose,2016,100004,0,0,0,Patel Residence,321 Oak St,,,Camrose,AB,T4V1A4,Canada,18,6,2,A1,SW,12,45,23,4,049,RESIDENTIAL,,321,Oak St,0.30,104,175000.00,175000.00,0.00,175000.00,0.00,0.00,175000.00,0.00,0.00,L1,101
0049,Camrose,2016,100005,0,1,0,Nguyen Farm,654 Rural Route 2,,,Camrose,AB,T4V1A5,Canada,9,3,11,B2,SW,12,45,23,4,049,AGRICULTURAL,,654,Rural Route 2,80.00,105,285000.00,0.00,0.00,0.00,285000.00,0.00,285000.00,0.00,0.00,L2,201
0049,Camrose,2016,100006,0,0,0,Brown Residence,987 Elm St,,,Camrose,AB,T4V1A6,Canada,22,8,9,A1,SW,12,45,23,4,049,RESIDENTIAL,,987,Elm St,0.22,106,160000.00,160000.00,0.00,160000.00,0.00,0.00,160000.00,0.00,0.00,L1,100
0049,Camrose,2016,100007,0,1,0,Klein Vacant Lot,111 New Ave,,,Camrose,AB,T4V1A7,Canada,14,5,6,A1,SW,12,45,23,4,049,VACANT,,111,New Ave,0.18,107,90000.00,90000.00,0.00,90000.00,0.00,0.00,90000.00,0.00,0.00,L1,105
0049,Camrose,2016,100008,0,0,0,Garcia Retail Centre,222 Market St,,,Camrose,AB,T4V1A8,Canada,5,1,8,C3,SW,12,45,23,4,049,COMMERCIAL,,222,Market St,0.95,108,410000.00,0.00,410000.00,410000.00,0.00,0.00,410000.00,0.00,0.00,L3,301
0049,Camrose,2016,100009,0,1,0,Wilson Residence,333 Pine St,,,Camrose,AB,T4V1A9,Canada,17,7,1,A1,SW,12,45,23,4,049,RESIDENTIAL,,333,Pine St,0.28,109,185000.00,185000.00,0.00,185000.00,0.00,0.00,185000.00,0.00,0.00,L1,102
0049,Camrose,2016,100010,0,0,0,Kowalski Farm,444 Rural Route 5,,,Camrose,AB,T4V1A10,Canada,20,9,4,B2,SW,12,45,23,4,049,AGRICULTURAL,,444,Rural Route 5,95.00,110,395000.00,0.00,0.00,0.00,395000.00,0.00,395000.00,0.00,0.00,L2,202
;
    run;

proc print data=WORK.camrose_49 (obs=10) noobs;
    var MunicipalityCode MunicipalName RollNumber AsseName City Prov TotalTaxable PropClass;
    title "Camrose master file - Jenner compatibility bundle (synthetic sample rows)";
run;

proc means data=WORK.camrose_49 sum n;
    var Residential NonResidential TotalFarmland TotalTaxable;
    title "Assessment totals by category (synthetic sample)";
run;
