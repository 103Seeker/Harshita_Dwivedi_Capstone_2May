#!/usr/bin/env python
# coding: utf-8

# ## Phase2_Analytics_SQL
# 
# New notebook

# In[1]:


# Welcome to your new notebook
# Type here in the cell editor to add code!
df = spark.read.table("retailx_sales")
df.show()


# In[2]:


rdd = df.rdd
rdd_df = rdd.toDF()

rdd_df.show()


# In[3]:


high_value_df = df.filter(df.total_amount > 1500)

high_value_df.show()


# In[4]:


from pyspark.sql.functions import sum

city_revenue = df.groupBy("city").agg(
    sum("total_amount").alias("total_revenue")
)

city_revenue.show()


# In[5]:


df.createOrReplaceTempView("retail")


# In[6]:


spark.sql("""
SELECT product_id, SUM(total_amount) AS revenue
FROM retail
GROUP BY product_id
ORDER BY revenue DESC
LIMIT 5
""").show()


# In[7]:


from pyspark.sql.functions import month

df = df.withColumn("month", month("timestamp"))
df.createOrReplaceTempView("monthly")
spark.sql("""
SELECT month, SUM(total_amount) AS monthly_sales
FROM monthly
GROUP BY month
ORDER BY month
""").show()

