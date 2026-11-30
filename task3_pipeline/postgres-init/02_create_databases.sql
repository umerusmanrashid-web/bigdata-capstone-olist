-- Runs once on first volume creation, after the Week 1 seed (01_...).
-- airflow  : Airflow metadata database
-- olist_dw : small analytics "warehouse" that the Airflow ETL loads into (Task 3B)
CREATE DATABASE airflow;
CREATE DATABASE olist_dw;
