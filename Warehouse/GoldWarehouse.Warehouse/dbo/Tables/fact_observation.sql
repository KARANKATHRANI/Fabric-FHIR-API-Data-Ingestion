CREATE TABLE [dbo].[fact_observation] (

	[observation_key] varchar(8000) NULL, 
	[patient_key] varchar(8000) NULL, 
	[encounter_key] varchar(8000) NULL, 
	[status] varchar(8000) NULL, 
	[observation_name] varchar(8000) NULL, 
	[observation_code] varchar(8000) NULL, 
	[observation_display] varchar(8000) NULL, 
	[observation_date] varchar(8000) NULL, 
	[issued] varchar(8000) NULL, 
	[numeric_value] float NULL, 
	[unit] varchar(8000) NULL, 
	[integer_value] bigint NULL, 
	[string_value] varchar(8000) NULL, 
	[coded_value] varchar(8000) NULL, 
	[last_updated] varchar(8000) NULL
);