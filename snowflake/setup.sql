-- Optional. Run in a dedicated sandbox only after checking the active role and cost.
-- Provision these objects with an authorized role. Assign STOCK_LAB_ROLE to the lab user separately.
create role if not exists STOCK_LAB_ROLE;
create warehouse if not exists STOCK_LAB_WH warehouse_size = 'XSMALL'
    auto_suspend = 60 auto_resume = true initially_suspended = true;
create database if not exists STOCK_LAB;
create schema if not exists STOCK_LAB.RAW;
create schema if not exists STOCK_LAB.ANALYTICS;
grant usage on warehouse STOCK_LAB_WH to role STOCK_LAB_ROLE;
grant usage on database STOCK_LAB to role STOCK_LAB_ROLE;
grant usage, create table on schema STOCK_LAB.RAW to role STOCK_LAB_ROLE;
grant usage, create table, create view on schema STOCK_LAB.ANALYTICS to role STOCK_LAB_ROLE;
