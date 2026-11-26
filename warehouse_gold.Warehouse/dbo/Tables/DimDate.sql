CREATE TABLE [dbo].[DimDate] (
    [DateKey]    INT          NULL,
    [FullDate]   DATE         NULL,
    [Year]       INT          NULL,
    [Quarter]    INT          NULL,
    [Month]      INT          NULL,
    [MonthName]  VARCHAR (30) NULL,
    [DayOfMonth] INT          NULL,
    [DayOfWeek]  INT          NULL,
    [DayName]    VARCHAR (30) NULL,
    [IsWeekend]  INT          NOT NULL
);


GO