# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW olist.business.customers_information AS
# MAGIC SELECT 
# MAGIC   customer_id
# MAGIC   , customer_unique_id
# MAGIC   , customer_zip_code_prefix
# MAGIC   , customer_city
# MAGIC   , customer_state
# MAGIC   , EffectiveFrom
# MAGIC   , EffectiveTo
# MAGIC   , IsActive
# MAGIC FROM olist.gold.customers 

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.products_information as
# MAGIC select 
# MAGIC   product_id
# MAGIC   , product_category_name
# MAGIC   , product_category_name_english
# MAGIC   , product_description_lenght
# MAGIC   , product_name_lenght
# MAGIC   , product_height_cm
# MAGIC   , product_length_cm
# MAGIC   , product_width_cm
# MAGIC   , product_weight_g
# MAGIC   , product_photos_qty
# MAGIC   , EffectiveFrom
# MAGIC   , EffectiveTo
# MAGIC   , IsActive
# MAGIC from olist.gold.products

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.sellers_information as
# MAGIC select 
# MAGIC   seller_id
# MAGIC   , seller_zip_code_prefix
# MAGIC   , seller_city
# MAGIC   , seller_state
# MAGIC   , EffectiveFrom
# MAGIC   , EffectiveTo
# MAGIC   , IsActive
# MAGIC from olist.gold.sellers

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW olist.business.orders_information AS
# MAGIC SELECT 
# MAGIC   o.order_id
# MAGIC   , o.order_status
# MAGIC   , o.order_purchase_timestamp
# MAGIC   , o.order_approved_at
# MAGIC   , o.order_delivered_carrier_date
# MAGIC   , o.order_delivered_customer_date
# MAGIC   , o.order_estimated_delivery_date
# MAGIC   , o.customer_id
# MAGIC   , c.customer_zip_code_prefix
# MAGIC   , c.customer_state
# MAGIC   , c.customer_city
# MAGIC FROM olist.silver.orders o
# MAGIC   JOIN olist.gold.customers c
# MAGIC     ON o.customer_id = c.customer_id and c.IsActive = True
# MAGIC     

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW olist.business.order_events AS
# MAGIC select 
# MAGIC   order_id,
# MAGIC   action,
# MAGIC   timestamp
# MAGIC from olist.gold.order_events

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW olist.business.order_event_by_date AS
# MAGIC select
# MAGIC   date(timestamp) as date,
# MAGIC   action,
# MAGIC   count(*)
# MAGIC from olist.gold.order_events
# MAGIC group by action, date;

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.order_item_information as
# MAGIC select 
# MAGIC   oi.order_id
# MAGIC   , oi.product_id
# MAGIC   , oi.order_item_id
# MAGIC   , oi.seller_id
# MAGIC   , oi.shipping_limit_date
# MAGIC   , oi.price
# MAGIC   , oi.freight_value
# MAGIC   , s.seller_city
# MAGIC   , s.seller_state
# MAGIC   , s.seller_zip_code_prefix
# MAGIC   , p.product_category_name
# MAGIC   , p.product_category_name_english
# MAGIC   , p.product_description_lenght
# MAGIC   , p.product_height_cm
# MAGIC   , p.product_length_cm
# MAGIC   , p.product_weight_g 
# MAGIC   , p.product_name_lenght
# MAGIC   , p.product_photos_qty
# MAGIC from olist.silver.order_items oi
# MAGIC left join olist.gold.sellers s
# MAGIC   on oi.seller_id = s.seller_id and s.IsActive = True
# MAGIC left join olist.gold.products p
# MAGIC   on oi.product_id = p.product_id and p.IsActive = True

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.sales_by_date as
# MAGIC select 
# MAGIC   date(o.order_purchase_timestamp) as purchase_date
# MAGIC   , sum(oi.price) as total_price
# MAGIC from olist.silver.order_items oi
# MAGIC left join olist.silver.orders o 
# MAGIC   on oi.order_id = o.order_id
# MAGIC group by date(o.order_purchase_timestamp)

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.sales_by_customer as
# MAGIC select 
# MAGIC   date(o.order_purchase_timestamp) as purchase_date
# MAGIC   , o.customer_id
# MAGIC   , o.order_status
# MAGIC   , sum(oi.price) as total_price
# MAGIC from olist.silver.order_items oi
# MAGIC left join olist.silver.orders o 
# MAGIC   on oi.order_id = o.order_id
# MAGIC group by 
# MAGIC   date(o.order_purchase_timestamp)
# MAGIC   , o.customer_id
# MAGIC   , o.order_status

# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from olist.business.sales_by_customer

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.sales_by_seller as
# MAGIC select 
# MAGIC   date(o.order_purchase_timestamp) as purchase_date
# MAGIC   , s.seller_id
# MAGIC   , sum(oi.price) as total_price
# MAGIC from olist.silver.order_items oi
# MAGIC left join olist.silver.orders o 
# MAGIC   on oi.order_id = o.order_id
# MAGIC left join olist.gold.sellers s
# MAGIC   on oi.seller_id = s.seller_id and s.IsActive = True
# MAGIC group by 
# MAGIC   date(o.order_purchase_timestamp)
# MAGIC   , s.seller_id

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.sales_by_product as
# MAGIC select 
# MAGIC   date(o.order_purchase_timestamp) as purchase_date
# MAGIC   , p.product_id
# MAGIC   , p.product_category_name_english
# MAGIC   , sum(oi.price) as total_price
# MAGIC from olist.silver.order_items oi
# MAGIC left join olist.silver.orders o 
# MAGIC   on oi.order_id = o.order_id
# MAGIC left join olist.gold.products p
# MAGIC   on oi.product_id = p.product_id and p.IsActive = True
# MAGIC group by 
# MAGIC   date(o.order_purchase_timestamp)
# MAGIC   , p.product_id
# MAGIC   , p.product_category_name_english

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.order_payment_information as
# MAGIC select 
# MAGIC   op.order_id
# MAGIC   , op.payment_sequential
# MAGIC   , op.payment_type
# MAGIC   , op.payment_installments
# MAGIC   , op.payment_value
# MAGIC from olist.gold.order_payments op

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view olist.business.order_review_information as
# MAGIC select 
# MAGIC   order_id
# MAGIC   , review_id
# MAGIC   , review_score
# MAGIC   , review_comment_title
# MAGIC   , review_comment_message
# MAGIC   , review_creation_date
# MAGIC   , review_answer_timestamp
# MAGIC from olist.gold.order_reviews
# MAGIC where 
# MAGIC   review_score is not null
# MAGIC   or review_comment_title is not null
# MAGIC   or review_comment_message is not null

# COMMAND ----------

