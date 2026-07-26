CREATE TABLE [dbo].[fact_encounter] (

	[encounter_key] varchar(8000) NULL, 
	[patient_key] varchar(8000) NULL, 
	[status] varchar(8000) NULL, 
	[encounter_class] varchar(8000) NULL, 
	[encounter_class_name] varchar(8000) NULL, 
	[encounter_start] varchar(8000) NULL, 
	[encounter_end] varchar(8000) NULL, 
	[hospital] varchar(8000) NULL, 
	[length] bigint NULL, 
	[length_unit] varchar(8000) NULL, 
	[last_updated] varchar(8000) NULL
);