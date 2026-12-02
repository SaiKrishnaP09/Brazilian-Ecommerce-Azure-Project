
create view gold.final2
as 
select 
    *
from 
    OPENROWSET(
    BULK 'https://olistecomdatastorageac.dfs.core.windows.net/olistdata/Silver/',
    format = 'parquet'
  ) as reslut2
where order_status = 'delivered'

select * from gold.final2