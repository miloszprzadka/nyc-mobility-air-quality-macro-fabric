CREATE TABLE [dbo].[FactAirQualityDaily] (
    [DateKey]           INT             NULL,
    [LocationID]        INT             NULL,
    [LocationName]      VARCHAR (255)   NULL,
    [Latitude]          DECIMAL (9, 6)  NULL,
    [Longitude]         DECIMAL (9, 6)  NULL,
    [ParameterName]     VARCHAR (50)    NULL,
    [Units]             VARCHAR (50)    NULL,
    [MeasurementCount]  INT             NULL,
    [AvgPollutantValue] DECIMAL (12, 4) NULL,
    [MinPollutantValue] DECIMAL (12, 4) NULL,
    [MaxPollutantValue] DECIMAL (12, 4) NULL
);


GO