CREATE TABLE [dbo].[PowerBI_Refresh_Metadata] (

	[RefreshID] int NOT NULL, 
	[RefreshName] varchar(200) NOT NULL, 
	[RefreshType] varchar(50) NOT NULL, 
	[WorkspaceID] varchar(100) NOT NULL, 
	[ObjectID] varchar(100) NOT NULL, 
	[Enabled] bit NOT NULL, 
	[RetryCount] int NOT NULL, 
	[TimeoutMinutes] int NOT NULL, 
	[NotificationOption] varchar(50) NOT NULL, 
	[SequenceNo] int NULL, 
	[CreatedDate] datetime2(6) NOT NULL, 
	[ModifiedDate] datetime2(6) NULL
);