CREATE TABLE [dbo].[dim_date] (

	[date] date NULL, 
	[date_key] int NULL, 
	[year] int NULL, 
	[quarter] int NULL, 
	[month] int NULL, 
	[month_name] varchar(8000) NULL, 
	[day] int NULL, 
	[week] int NULL, 
	[day_name] varchar(8000) NULL
);