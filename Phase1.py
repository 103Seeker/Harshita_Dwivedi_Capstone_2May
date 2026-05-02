sales_df = spark.read.csv("Files/sales_data.csv", header=True, inferSchema=True)
customer_df = spark.read.csv("Files/customer_data.csv", header=True, inferSchema=True)
product_df = spark.read.csv("Files/product_data.csv", header=True, inferSchema=True)

sales_df.show()

rdd = sales_df.rdd

rdd_filtered = rdd.filter(lambda x: x.quantity > 0 and x.price > 0)

rdd_mapped = rdd_filtered.map(lambda x: (x.product_id, x.quantity * x.price))

rdd_reduced = rdd_mapped.reduceByKey(lambda a, b: a + b)

rdd_reduced.collect()


from pyspark.sql.functions import col

clean_sales_df = sales_df.filter(
    (col("quantity") > 0) & (col("price") > 0)
)

clean_sales_df = clean_sales_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

clean_sales_df.show()




final_df = clean_sales_df \
    .join(customer_df, "customer_id") \
    .join(product_df, "product_id")

final_df.show()



final_df.createOrReplaceTempView("retail")

spark.sql("""
SELECT category, SUM(total_amount) AS total_sales
FROM retail
GROUP BY category
ORDER BY total_sales DESC
""").show()


final_df.write.mode("overwrite").saveAsTable("retailx_sales")



spark.sql("SHOW TABLES").show()

