 -- CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<YOUR_MASTER_KEY_PASSWORD>';

-- CREATE DATABASE SCOPED CREDENTIAL skpallerla WITH IDENTITY = 'Managed Identity';



CREATE EXTERNAL FILE FORMAT extfileformat WITH (
    FORMAT_TYPE = PARQUET,
    DATA_COMPRESSION = 'org.apache.hadoop.io.compress.SnappyCodec'
);

CREATE EXTERNAL DATA SOURCE goldlayer WITH (
    LOCATION = 'https://olistecomdatastorageac.dfs.core.windows.net/olistdata/Gold',
    CREDENTIAL = skpallerla
);

CREATE EXTERNAL TABLE gold.finaltable WITH (
        LOCATION = 'finalServing',
        DATA_SOURCE = goldlayer,
        FILE_FORMAT = extfileformat
) AS
SELECT * FROM gold.final2;



