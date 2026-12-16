/*
    Creates the least-privilege login used by the consumer. SQLCMD mode; re-runnable.

    sqlcmd -S localhost,14333 -U sa -P "<sa-password>" -C -b -v AppLoginPassword="<app-password>" -i database/CreateAppLogin.sql

    The consumer only reads and inserts rows, so the login gets SELECT and INSERT on dbo.Messages and
    nothing else (no UPDATE, DELETE, DDL or access to other tables).
    Run CreateDatabases.sql and CreateMessagesTable.sql first. The password must not contain single quotes.
*/
SET NOCOUNT ON;
GO

IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'messaging_app')
BEGIN
    CREATE LOGIN [messaging_app] WITH PASSWORD = N'$(AppLoginPassword)', CHECK_POLICY = ON, DEFAULT_DATABASE = [MessagesDb];
    PRINT N'Created login messaging_app.';
END
ELSE
BEGIN
    ALTER LOGIN [messaging_app] WITH PASSWORD = N'$(AppLoginPassword)';
    PRINT N'Login messaging_app already exists; password updated.';
END
GO

USE [MessagesDb];
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = N'messaging_app')
    CREATE USER [messaging_app] FOR LOGIN [messaging_app];
GRANT SELECT, INSERT ON OBJECT::dbo.Messages TO [messaging_app];
PRINT N'messaging_app can SELECT and INSERT dbo.Messages in MessagesDb.';
GO

USE [MessagesDb_Test];
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = N'messaging_app')
    CREATE USER [messaging_app] FOR LOGIN [messaging_app];
GRANT SELECT, INSERT ON OBJECT::dbo.Messages TO [messaging_app];
PRINT N'messaging_app can SELECT and INSERT dbo.Messages in MessagesDb_Test.';
GO
