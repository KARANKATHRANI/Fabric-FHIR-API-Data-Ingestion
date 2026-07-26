CREATE TABLE [dbo].[pipeline_execution_log] (

	[run_id] uniqueidentifier NULL, 
	[pipeline_name] varchar(100) NULL, 
	[execution_time] datetime2(6) NULL, 
	[status] varchar(20) NULL, 
	[remarks] varchar(500) NULL
);