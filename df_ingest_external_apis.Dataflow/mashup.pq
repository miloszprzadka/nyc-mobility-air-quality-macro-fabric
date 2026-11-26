[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared Param_OpenAqApiKey = "8613478cc65e7e32398483e167adfda7223837d9a123ea1ae6329d348250210d" meta [IsParameterQuery = true, IsParameterQueryRequired = false, Type = type text];
shared Raw_OpenAQ_Sensors = let
  Response = Json.Document(
    Web.Contents(
      "https://api.openaq.org",
      [
        RelativePath = "v3/locations",
        Query = [
          bbox = "-74.2591,40.4774,-73.7004,40.9176",
          limit = "100"
        ],
        Headers = [
          #"X-API-Key" = Param_OpenAqApiKey
        ]
      ]
    )
  ),
  Results = Response[results],
  ToTable = Table.FromList(Results, Splitter.SplitByNothing(), null, null, ExtraValues.Error),
  ExpandedLoc = Table.ExpandRecordColumn(ToTable, "Column1", {"id", "name", "coordinates", "sensors"}, {"location_id", "location_name", "coordinates", "sensors"}),
  ExpandedCoords = Table.ExpandRecordColumn(ExpandedLoc, "coordinates", {"latitude", "longitude"}),
  ExpandedSensorsList = Table.ExpandListColumn(ExpandedCoords, "sensors"),
  ExpandedSensors = Table.ExpandRecordColumn(ExpandedSensorsList, "sensors", {"id", "parameter"}, {"sensor_id", "parameter"}),
  ExpandedParam = Table.ExpandRecordColumn(ExpandedSensors, "parameter", {"name", "units"}, {"parameter_name", "units"}),
  FilteredParams = Table.SelectRows(ExpandedParam, each List.Contains({"pm25", "no2", "o3"}, [parameter_name])),
  TopSensors = Table.FirstN(FilteredParams, 15) 
in
  TopSensors;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Raw_OpenAQ_Measurments_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared Raw_OpenAQ_Measurments = let
    DateFrom = "2025-01-01",
    DateTo = "2025-12-31",
    Limit = 1000,
    MaxPages = 5,
    GetSensorData = (SensorId as any) =>
        let
            GetPage = (PageNum as number) =>
                let
                    Response = Json.Document(
                        Web.Contents(
                            "https://api.openaq.org",
                            [
                                RelativePath = "v3/sensors/" & Text.From(SensorId) & "/days",
                                Query = [
                                    limit = Text.From(Limit),
                                    page = Text.From(PageNum),
                                    date_from = DateFrom,
                                    date_to = DateTo
                                ],
                                Headers = [
                                    #"X-API-Key" = Param_OpenAqApiKey
                                ]
                            ]
                        )
                    ),
                    Results = try Response[results] otherwise {}
                in
                    Results,
            Pages = List.Generate(
                () => [Page = 1, Data = GetPage(1)],
                each [Page] <= MaxPages and List.Count([Data]) > 0,
                each [Page = [Page] + 1, Data = GetPage([Page] + 1)],
                each [Data]
            ),
            Combined = List.Combine(Pages)
        in
            Combined,
    Source = Raw_OpenAQ_Sensors,
    AddedMeasurements = Table.AddColumn(Source, "measurements", each GetSensorData([sensor_id])),
    ExpandedList = Table.ExpandListColumn(AddedMeasurements, "measurements"),
    FilteredNonNull = Table.SelectRows(ExpandedList, each [measurements] <> null),
    ExpandedRec = Table.ExpandRecordColumn(FilteredNonNull, "measurements", {"value", "period"}),
    ExpandedPeriod = Table.ExpandRecordColumn(ExpandedRec, "period", {"datetimeFrom", "datetimeTo"}),
    ExpandedDateFrom = Table.ExpandRecordColumn(ExpandedPeriod, "datetimeFrom", {"utc"}, {"datetime_from_utc"}),
    ExpandedDateTo = Table.ExpandRecordColumn(ExpandedDateFrom, "datetimeTo", {"utc"}, {"datetime_to_utc"}),
    ChangedTypes = Table.TransformColumnTypes(
        ExpandedDateTo,
        {
            {"location_id", Int64.Type},
            {"location_name", type text},
            {"latitude", type number},
            {"longitude", type number},
            {"sensor_id", Int64.Type},
            {"parameter_name", type text},
            {"units", type text},
            {"value", type number},
            {"datetime_from_utc", type datetime},
            {"datetime_to_utc", type datetime}
        },
        "en-US"
    )
in
    ChangedTypes;
shared Raw_OpenAQ_Measurments_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = true]),
  Navigation_1 = Pattern{[workspaceId = "75c1f13b-5e07-4e54-8043-3d1bf514e1cf"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "e94556f4-b2bf-4a56-9c73-f95037f24f8e"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "openaq_bronze", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Raw_Worldbank_Gdp_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared Raw_Worldbank_Gdp = let
    Source = Json.Document(
        Web.Contents(
            "https://api.worldbank.org/v2/country/USA/indicator/NY.GDP.MKTP.CD",
            [
                Query = [
                    format = "json",
                    per_page = "100"
                ]
            ]
        )
    ),
    DataList = Source{1},
    ToTable = Table.FromList(DataList, Splitter.SplitByNothing(), null, null, ExtraValues.Error),
    ExpandedRecords = Table.ExpandRecordColumn(ToTable, "Column1", {"countryiso3code", "date", "value", "unit", "obs_status"}),
    ChangedTypes = Table.TransformColumnTypes(ExpandedRecords, {{"countryiso3code", type text}, {"date", Int64.Type}, {"value", type number}, {"unit", type text}, {"obs_status", type text}})
in
    ChangedTypes;
shared Raw_Worldbank_Gdp_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = true]),
  Navigation_1 = Pattern{[workspaceId = "75c1f13b-5e07-4e54-8043-3d1bf514e1cf"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "e94556f4-b2bf-4a56-9c73-f95037f24f8e"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "worldbank_gdp_bronze", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Raw_Ecb_Fx_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared Raw_Ecb_Fx = let
    Source = Csv.Document(
        Web.Contents(
            "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A",
            [
                Query = [
                    format = "csvdata"
                ]
            ]
        ),
        [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]
    ),
    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    SelectedColumns = Table.SelectColumns(PromotedHeaders, {"CURRENCY", "CURRENCY_DENOM", "TIME_PERIOD", "OBS_VALUE"}),
    FilteredValidValues = Table.SelectRows(SelectedColumns, each [OBS_VALUE] <> null and [OBS_VALUE] <> ""),
    ChangedTypes = Table.TransformColumnTypes(FilteredValidValues, {{"CURRENCY", type text}, {"CURRENCY_DENOM", type text}, {"TIME_PERIOD", type date}, {"OBS_VALUE", type number}}, "en-US")
in
    ChangedTypes;
shared Raw_Ecb_Fx_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = true]),
  Navigation_1 = Pattern{[workspaceId = "75c1f13b-5e07-4e54-8043-3d1bf514e1cf"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "e94556f4-b2bf-4a56-9c73-f95037f24f8e"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "ecb_fx_bronze", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
