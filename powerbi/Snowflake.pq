// Optional Power Query function. Pass the server, warehouse, and GOLD_LATEST or GOLD_DAILY.
// Use Snowflake credentials in Power BI's credential manager.
(server as text, warehouse as text, goldTable as text) as table =>
let
    Connection = Snowflake.Databases(server, warehouse),
    Database = Connection{[Name="STOCK_LAB", Kind="Database"]}[Data],
    Schema = Database{[Name="ANALYTICS", Kind="Schema"]}[Data],
    Data = Schema{[Name=goldTable, Kind="Table"]}[Data],
    Names = Table.TransformColumnNames(Data, Text.Lower),
    Ready = if goldTable = "GOLD_LATEST"
        then Table.TransformColumnTypes(Names, {{"quoted_at", type text}}, "en-US")
        else Table.TransformColumnTypes(Names, {{"quote_day", type date}}, "en-US")
in
    Ready
