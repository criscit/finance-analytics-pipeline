select platform_name, description_key
from {{ ref('transaction_rules') }}
group by platform_name, description_key
having count(*) > 1
