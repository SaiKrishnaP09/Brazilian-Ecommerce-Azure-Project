select top 100 *
from OPENROWSET(
    BULK 'https://olistecomdatastorageac.dfs.core.windows.net/olistdata/Silver/',
    format = 'parquet'
) as reslut1


