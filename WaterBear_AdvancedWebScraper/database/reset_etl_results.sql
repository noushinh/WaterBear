USE MY_CUSTOM_BOT;
GO

-- Reset ETL-generated tables only. Keep SearchTerms as the baseline input set.
IF OBJECT_ID('dbo.ScreenshotCaptures', 'U') IS NOT NULL
BEGIN
	EXEC(N'DELETE FROM dbo.ScreenshotCaptures');
END
GO

DELETE FROM dbo.TermFrequencies;
GO

DELETE FROM dbo.CleanResults;
GO

DELETE FROM dbo.RawResults;
GO