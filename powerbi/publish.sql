SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRANSACTION;
DECLARE @lock int;
EXEC @lock = sys.sp_getapplock @Resource='StockLabPublish', @LockMode='Exclusive', @LockTimeout=10000;
IF @lock < 0 THROW 51000, 'Another Gold publish is in progress', 1;
IF OBJECT_ID('dbo.Latest','U') IS NULL
    CREATE TABLE dbo.Latest(
        symbol nvarchar(32) NOT NULL PRIMARY KEY, quoted_at nvarchar(40) NOT NULL,
        price decimal(24,8) NOT NULL CHECK(price>0), previous_price decimal(24,8),
        change_pct float, samples bigint NOT NULL CHECK(samples>0),
        published_utc varchar(19) NOT NULL);
IF OBJECT_ID('dbo.Daily','U') IS NULL
    CREATE TABLE dbo.Daily(
        symbol nvarchar(32) NOT NULL, quote_day date NOT NULL,
        samples bigint NOT NULL CHECK(samples>0),
        first_price decimal(24,8) NOT NULL, high_price decimal(24,8) NOT NULL,
        low_price decimal(24,8) NOT NULL, last_price decimal(24,8) NOT NULL,
        PRIMARY KEY(symbol,quote_day), CHECK(low_price>0 AND high_price>=low_price));
IF OBJECT_ID('dbo.Publication','U') IS NULL
    CREATE TABLE dbo.Publication(id int PRIMARY KEY CHECK(id=1), run_id varchar(32) NOT NULL, published_utc datetime2 NOT NULL);
DECLARE @stamp datetime2=SYSUTCDATETIME();
DELETE FROM dbo.Daily;
DELETE FROM dbo.Latest;
INSERT dbo.Latest(symbol,quoted_at,price,previous_price,change_pct,samples,published_utc)
SELECT symbol,quoted_at,price,CONVERT(decimal(24,8),NULLIF(previous_price,'')),
       CONVERT(float,NULLIF(change_pct,'')),samples,CONVERT(varchar(19),@stamp,120)
FROM OPENJSON(@latest) WITH (
    symbol nvarchar(32), quoted_at nvarchar(40), price decimal(24,8), previous_price varchar(60),
    change_pct varchar(60), samples bigint);
INSERT dbo.Daily(symbol,quote_day,samples,first_price,high_price,low_price,last_price)
SELECT symbol,quote_day,samples,first_price,high_price,low_price,last_price
FROM OPENJSON(@daily) WITH (
    symbol nvarchar(32), quote_day date, samples bigint, first_price decimal(24,8),
    high_price decimal(24,8), low_price decimal(24,8), last_price decimal(24,8));
IF (SELECT COUNT(*) FROM dbo.Latest) <> @nLatest OR @nLatest=0
    OR (SELECT COUNT(*) FROM dbo.Daily) <> @nDaily OR @nDaily=0
    OR EXISTS (SELECT 1 FROM dbo.Latest WHERE TRY_CONVERT(datetimeoffset,quoted_at) IS NULL)
    OR EXISTS (SELECT symbol,samples FROM dbo.Latest EXCEPT SELECT symbol,SUM(samples) FROM dbo.Daily GROUP BY symbol)
    OR EXISTS (SELECT symbol FROM dbo.Daily EXCEPT SELECT symbol FROM dbo.Latest)
    THROW 51001, 'Inconsistent Gold snapshot', 1;
DELETE FROM dbo.Publication;
INSERT dbo.Publication VALUES(1,@runId,@stamp);
COMMIT TRANSACTION;
SELECT CONCAT('Power BI published ',run_id,' UTC ',CONVERT(varchar(19),published_utc,120),
              ' Latest=',@nLatest,' Daily=',@nDaily) FROM dbo.Publication;
