IF DB_ID('MY_CUSTOM_BOT') IS NULL
BEGIN
	CREATE DATABASE MY_CUSTOM_BOT;
END;
GO

USE MY_CUSTOM_BOT;
GO

IF OBJECT_ID('dbo.ScreenshotCaptures', 'U') IS NOT NULL DROP TABLE dbo.ScreenshotCaptures;
IF OBJECT_ID('dbo.TermFrequencies', 'U') IS NOT NULL DROP TABLE dbo.TermFrequencies;
IF OBJECT_ID('dbo.CleanResults', 'U') IS NOT NULL DROP TABLE dbo.CleanResults;
IF OBJECT_ID('dbo.RawResults', 'U') IS NOT NULL DROP TABLE dbo.RawResults;
IF OBJECT_ID('dbo.SearchTerms', 'U') IS NOT NULL DROP TABLE dbo.SearchTerms;
GO

CREATE TABLE dbo.SearchTerms (
	id INT IDENTITY(1,1) PRIMARY KEY,
	term_text NVARCHAR(500) NOT NULL,
	group_name NVARCHAR(200) NULL
);
GO

CREATE TABLE dbo.RawResults (
	id INT IDENTITY(1,1) PRIMARY KEY,
	term_id INT NOT NULL,
	engine NVARCHAR(50) NOT NULL,
	pipeline_mode NVARCHAR(20) NOT NULL DEFAULT 'regular',
	raw_url NVARCHAR(2048) NOT NULL,
	scraped_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
	CONSTRAINT FK_RawResults_SearchTerms FOREIGN KEY (term_id)
		REFERENCES dbo.SearchTerms(id)
		ON DELETE CASCADE
);
GO

CREATE TABLE dbo.CleanResults (
	id INT IDENTITY(1,1) PRIMARY KEY,
	raw_id INT NOT NULL,
	pipeline_mode NVARCHAR(20) NOT NULL DEFAULT 'regular',
	clean_url NVARCHAR(2048) NOT NULL,
	is_ocr_derived BIT NOT NULL DEFAULT 0,
	CONSTRAINT FK_CleanResults_RawResults FOREIGN KEY (raw_id)
		REFERENCES dbo.RawResults(id)
		ON DELETE CASCADE
);
GO

CREATE TABLE dbo.ScreenshotCaptures (
	id INT IDENTITY(1,1) PRIMARY KEY,
	term_id INT NOT NULL,
	engine NVARCHAR(50) NOT NULL,
	search_url NVARCHAR(2048) NOT NULL,
	screenshot_path NVARCHAR(1024) NOT NULL,
	ocr_text NVARCHAR(MAX) NULL,
	ocr_url_count INT NOT NULL DEFAULT 0,
	pyshark_url_count INT NOT NULL DEFAULT 0,
	total_candidate_count INT NOT NULL DEFAULT 0,
	captured_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
	CONSTRAINT FK_ScreenshotCaptures_SearchTerms FOREIGN KEY (term_id)
		REFERENCES dbo.SearchTerms(id)
		ON DELETE CASCADE
);
GO

CREATE TABLE dbo.TermFrequencies (
	id INT IDENTITY(1,1) PRIMARY KEY,
	clean_url_id INT NOT NULL,
	term_id INT NOT NULL,
	frequency_count INT NOT NULL DEFAULT 0,
	CONSTRAINT FK_TermFrequencies_CleanResults FOREIGN KEY (clean_url_id)
		REFERENCES dbo.CleanResults(id)
		ON DELETE CASCADE,
	CONSTRAINT FK_TermFrequencies_SearchTerms FOREIGN KEY (term_id)
		REFERENCES dbo.SearchTerms(id)
		ON DELETE NO ACTION
);
GO

CREATE INDEX IX_RawResults_TermEngine ON dbo.RawResults(term_id, engine);
CREATE INDEX IX_RawResults_ModeTermEngine ON dbo.RawResults(pipeline_mode, term_id, engine);
CREATE INDEX IX_CleanResults_CleanUrl ON dbo.CleanResults(clean_url);
CREATE INDEX IX_CleanResults_ModeUrl ON dbo.CleanResults(pipeline_mode, clean_url);
CREATE INDEX IX_TermFrequencies_TermCount ON dbo.TermFrequencies(term_id, frequency_count DESC);
CREATE INDEX IX_ScreenshotCaptures_TermEngine ON dbo.ScreenshotCaptures(term_id, engine, captured_at DESC);
GO
