CREATE TABLE [dbo].[DimFX] (
    [DateKey]       INT             NULL,
    [FXDate]        DATE            NULL,
    [Currency]      VARCHAR (10)    NULL,
    [CurrencyDenom] VARCHAR (10)    NULL,
    [USDPerEURRate] DECIMAL (18, 6) NULL,
    [EURPerUSDRate] DECIMAL (18, 6) NULL,
    [IsBusinessDay] BIT             NULL
);


GO