# Databricks notebook source
df=spark.read\
    .option("header" , "true")\
        .option("inferschema" , "true")\
            .csv("/Volumes/project_cl/product_schema/product-volume/sales_data2.csv")

# COMMAND ----------

df.show(2)   # show()  view the dataframe
df.printSchema() # printschema( )  dataframe ka structure (schema) dikhta h 

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1️⃣ What is select()?
# MAGIC
# MAGIC select() is used to choose specific columns from a DataFrame.
# MAGIC
# MAGIC It works like SELECT in SQL
# MAGIC
# MAGIC It returns a new DataFrame
# MAGIC
# MAGIC It does not modify the original DataFrame
# MAGIC
# MAGIC It is a transformation (lazy execution)

# COMMAND ----------

df.select("city").show(2)  # select a single column

df.select("city" , "state").show(2)  # Select Multiple Columns

df.select("*").show(3) # select all columns

from pyspark.sql.functions import col
df.select(col("city"),col("state")).show(2) # select columns using col()

df.select(col("customer_name").alias("customer"), col("city").alias("new_city")).show(2)   # select with column alias(rename is output)


df.select(col("order_id"),
          (col("quantity")*col("price")).alias("total_amount")) .show(2) # select with expressions 
          # create derived columns using select().


# COMMAND ----------

# MAGIC %md
# MAGIC ### What is filter() / where()?
# MAGIC   -> filter() and where() are used to filter rows based on a condition.
# MAGIC
# MAGIC   -> They work like WHERE clause in SQL
# MAGIC
# MAGIC   -> They return a new DataFrame
# MAGIC
# MAGIC   -> They do not change the original DataFrame
# MAGIC
# MAGIC   -> Both are exactly the same (only name is different)
# MAGIC

# COMMAND ----------

df.where(df.price>10000).show(6) # filter rowa using single codition

df.where(
  (df.country=='india') & (df.price>30000)
).show(2) # filter with multiple condition (and)


df.where(
  (df.payment_mode=='upi')|(df.payment_mode=="card")
).show(2) # filter with or condition


df.where(~(df.order_status=="cancelled")).show(2) # filter using not contion


df.where(df.country.isin("india","USA")).show(2) # filter using isin() , filter mutiple values





# COMMAND ----------

# MAGIC %md
# MAGIC ### What is withColumn()?
# MAGIC
# MAGIC -> withColumn() is used to:
# MAGIC
# MAGIC -> Add a new column to a DataFrame
# MAGIC
# MAGIC -> Modify (update) an existing column
# MAGIC
# MAGIC -> It always returns a new DataFrame
# MAGIC
# MAGIC -> Original DataFrame remains unchanged
# MAGIC
# MAGIC -> It is a transformation (lazy execution)
# MAGIC
# MAGIC 👉 Very commonly used in ETL pipelines
# MAGIC
# MAGIC ### Basic Syntax
# MAGIC
# MAGIC ## df.withColumn("new_column_name", expression)
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import col
#create  total_amount= quantity*price
df2=df.withColumn("total_amount" , col("quantity")*col("price"))
df2.show(2)  # add a new column (most common use)

# increase price by 10%
df2=df.withColumn("price" , col("price")*1.10)
df2.show(2)  # modify/update as existing column


from pyspark.sql.functions import lit
df2=df.withColumn("country_name",lit("india"))
df2.show(2) # add constant value column(lit())


from pyspark.sql.functions import when , col

df2=df.withColumn(
    "discount_flag",
    when(col("price")>30000 , "yes").otherwise("no")
)
df2.show(2) # add conditional column(when/otherwise)


df2=df\
    .withColumn("total_amount",col("quantity")*col("price"))\
        .withColumn("tax",col("total_amount")*0.18)
df2.show(2) # multiple withColumn() useage




# COMMAND ----------

# MAGIC %md
# MAGIC ### What is withColumnRenamed()?
# MAGIC
# MAGIC withColumnRenamed() is used to rename an existing column in a DataFrame.
# MAGIC
# MAGIC It changes only the column name
# MAGIC
# MAGIC It does not change data or data type
# MAGIC
# MAGIC It returns a new DataFrame
# MAGIC
# MAGIC Original DataFrame remains unchanged
# MAGIC
# MAGIC It is a transformation (lazy execution)
# MAGIC
# MAGIC
# MAGIC ### Basic Syntax 
# MAGIC
# MAGIC ##      df.withColumnRenamed("old_column_name", "new_column_name")
# MAGIC

# COMMAND ----------

# rename a single column 
df2=df.withColumnRenamed("customer_name","customer")
df2.show(2)

# rename multiple columns(chaining)
df2=df\
    .withColumnRenamed("order_id","orderid")\
        .withColumnRenamed("order_date","orderdate")
df2.show(2)

# COMMAND ----------

# MAGIC %md
# MAGIC ### What is drop()?
# MAGIC
# MAGIC drop() is used to remove (delete) columns from a DataFrame.
# MAGIC
# MAGIC It removes one or more columns
# MAGIC
# MAGIC It returns a new DataFrame
# MAGIC
# MAGIC Original DataFrame remains unchanged
# MAGIC
# MAGIC It is a transformation (lazy execution)
# MAGIC
# MAGIC
# MAGIC ### Basic Syntax
# MAGIC
# MAGIC ## df.drop("column_name")

# COMMAND ----------

df.show(2)

# drop a single column
df2=df.drop("order_status")
df2.show(2)

# drop multiple columns
df2=df.drop("state","city","country")
df2.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### What is distinct()?
# MAGIC
# MAGIC distinct() is used to remove duplicate rows from a DataFrame.
# MAGIC
# MAGIC It works on entire rows, not single columns
# MAGIC
# MAGIC Returns a new DataFrame
# MAGIC
# MAGIC Original DataFrame remains unchanged
# MAGIC
# MAGIC It is a transformation
# MAGIC
# MAGIC
# MAGIC ### Basic Syntax 
# MAGIC ##            df.distinct()
# MAGIC

# COMMAND ----------

# remove duplicate rows
df2=df.distinct()
df2.show(2)


# COMMAND ----------

# MAGIC %md
# MAGIC ### What is limit()?
# MAGIC
# MAGIC limit() is used to restrict the number of rows returned.
# MAGIC
# MAGIC Similar to SQL LIMIT
# MAGIC
# MAGIC Returns a new DataFrame
# MAGIC
# MAGIC Mostly used for testing & debugging
# MAGIC
# MAGIC It is a transformation
# MAGIC
# MAGIC
# MAGIC ### Basic Syntax
# MAGIC ## df.limit(n)

# COMMAND ----------

df2=df.limit(5)
df2.show(2)

# COMMAND ----------

# MAGIC %md
# MAGIC ### What is sort() / orderBy()?
# MAGIC
# MAGIC Both are used to sort rows based on one or more columns.
# MAGIC
# MAGIC 👉 No difference between them
# MAGIC
# MAGIC sort() == orderBy()
# MAGIC
# MAGIC
# MAGIC Returns a new DataFrame
# MAGIC
# MAGIC Causes shuffle
# MAGIC
# MAGIC Transformation

# COMMAND ----------

df2=df.orderBy("price")
df2.show()
# sort is ascending order


df2=df.orderBy(df.price.desc())
df2.show(2) # sort id descending order

df2 = df.orderBy("country", df.price.desc())
df2.show() #Sort by Multiple Columns


# COMMAND ----------

