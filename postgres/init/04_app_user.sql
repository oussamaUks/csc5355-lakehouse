-- Application user used by the data generator (least privilege: DML only)
CREATE ROLE shop_app WITH LOGIN PASSWORD 'shop_app_pw';
GRANT USAGE ON SCHEMA shop TO shop_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA shop TO shop_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA shop TO shop_app;
