select product_id, sku, name as product_name, category, price, stock
from {{ source('silver', 'products') }}
