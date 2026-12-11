select customer_id, first_name || ' ' || last_name as customer_name, email, city, region, segment,
       created_at
from {{ source('silver', 'customers') }}
