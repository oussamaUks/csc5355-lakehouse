-- =====================================================================
-- Static seed: product catalog (customers/orders come from the generator)
-- =====================================================================
SET search_path TO shop, public;

INSERT INTO products (sku, name, category, price, stock) VALUES
 ('ELE-0001','Smartphone X12','electronics',3499.00,120),
 ('ELE-0002','Wireless Earbuds','electronics',449.00,400),
 ('ELE-0003','Laptop Pro 14','electronics',11999.00,45),
 ('ELE-0004','Smartwatch S3','electronics',1299.00,150),
 ('ELE-0005','Bluetooth Speaker','electronics',399.00,300),
 ('HOM-0001','Argan Oil Diffuser','home',249.00,200),
 ('HOM-0002','Ceramic Tagine Pot','home',189.00,350),
 ('HOM-0003','Berber Wool Rug','home',2199.00,40),
 ('HOM-0004','Copper Tea Set','home',549.00,90),
 ('HOM-0005','LED Desk Lamp','home',299.00,260),
 ('FAS-0001','Leather Babouches','fashion',279.00,500),
 ('FAS-0002','Linen Djellaba','fashion',899.00,120),
 ('FAS-0003','Running Shoes','fashion',749.00,220),
 ('FAS-0004','Denim Jacket','fashion',599.00,180),
 ('FAS-0005','Sunglasses','fashion',349.00,300),
 ('BEA-0001','Argan Oil 100ml','beauty',159.00,800),
 ('BEA-0002','Black Soap Savon Beldi','beauty',59.00,900),
 ('BEA-0003','Rose Water Toner','beauty',89.00,700),
 ('BEA-0004','Ghassoul Clay Mask','beauty',79.00,650),
 ('BEA-0005','Perfume Oud 50ml','beauty',699.00,140),
 ('GRO-0001','Medjool Dates 1kg','grocery',129.00,600),
 ('GRO-0002','Saffron 5g','grocery',249.00,300),
 ('GRO-0003','Olive Oil 1L','grocery',99.00,900),
 ('GRO-0004','Mint Green Tea 500g','grocery',69.00,1000),
 ('GRO-0005','Amlou Spread 250g','grocery',119.00,400),
 ('SPO-0001','Yoga Mat','sports',229.00,250),
 ('SPO-0002','Football Size 5','sports',199.00,300),
 ('SPO-0003','Dumbbell Set 20kg','sports',899.00,60),
 ('SPO-0004','Cycling Helmet','sports',459.00,110),
 ('SPO-0005','Camping Tent 3P','sports',1399.00,35);
