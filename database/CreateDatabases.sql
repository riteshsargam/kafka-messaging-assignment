/*
    Creates the application database and the separate test database.
    Re-runnable: databases that already exist are left unchanged.

    sqlcmd -S localhost,14333 -U sa -P "<sa-password>" -C -b -i database/CreateDatabases.sql
*/
SET NOCOUNT ON;

IF DB_ID(N'MessagesDb') IS NULL
BEGIN
    CREATE DATABASE [MessagesDb];
    PRINT N'Created database MessagesDb.';
END
ELSE
    PRINT N'Database MessagesDb already exists.';
GO

IF DB_ID(N'MessagesDb_Test') IS NULL
BEGIN
    CREATE DATABASE [MessagesDb_Test];
    PRINT N'Created database MessagesDb_Test.';
END
ELSE
    PRINT N'Database MessagesDb_Test already exists.';
GO
