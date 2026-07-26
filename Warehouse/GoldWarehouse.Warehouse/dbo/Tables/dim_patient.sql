CREATE TABLE [dbo].[dim_patient] (

	[patient_key] varchar(8000) NULL, 
	[gender] varchar(8000) NULL, 
	[birth_date] varchar(8000) NULL, 
	[active] bit NULL, 
	[last_updated] varchar(8000) NULL, 
	[effective_from] datetime2(6) NULL
);