CREATE TABLE [dbo].[FactTaxiDaily] (
    [DateKey]            INT             NULL,
    [PickupZoneKey]      INT             NULL,
    [TotalTrips]         INT             NULL,
    [TotalPassengers]    BIGINT          NULL,
    [TotalDistanceMiles] DECIMAL (18, 2) NULL,
    [AvgDistanceMiles]   DECIMAL (10, 2) NULL,
    [AvgDurationMinutes] DECIMAL (10, 2) NULL,
    [TotalFareUSD]       DECIMAL (18, 2) NULL,
    [TotalTipUSD]        DECIMAL (18, 2) NULL,
    [TotalRevenueUSD]    DECIMAL (18, 2) NULL,
    [AvgFareUSD]         DECIMAL (10, 2) NULL,
    [AvgRevenueUSD]      DECIMAL (10, 2) NULL,
    [TotalRevenueEUR]    DECIMAL (18, 2) NULL,
    [AvgRevenueEUR]      DECIMAL (10, 2) NULL
);


GO