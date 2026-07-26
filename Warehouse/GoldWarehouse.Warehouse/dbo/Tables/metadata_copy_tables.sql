CREATE TABLE [dbo].[metadata_copy_tables] (

	[pipeline_id] int NULL, 
	[source_table] varchar(100) NULL, 
	[target_schema] varchar(100) NULL, 
	[target_table] varchar(100) NULL, 
	[load_type] varchar(20) NULL, 
	[write_mode] varchar(20) NULL, 
	[is_active] bit NULL, 
	[created_date] datetime2(6) NULL
);