CREATE TABLE [dbo].[fact_condition] (

	[condition_key] varchar(8000) NULL, 
	[patient_key] varchar(8000) NULL, 
	[encounter_key] varchar(8000) NULL, 
	[clinical_status] varchar(8000) NULL, 
	[verification_status] varchar(8000) NULL, 
	[severity] varchar(8000) NULL, 
	[condition_name] varchar(8000) NULL, 
	[condition_code] varchar(8000) NULL, 
	[condition_display] varchar(8000) NULL, 
	[recorded_date] varchar(8000) NULL, 
	[onset_date_time] varchar(8000) NULL, 
	[last_updated] varchar(8000) NULL
);