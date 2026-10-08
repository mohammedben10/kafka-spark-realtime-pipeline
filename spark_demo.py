from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("demo").getOrCreate()

# Tell Spark to create only 4 shuffle partitions instead of the default 200
spark.conf.set("spark.sql.shuffle.partitions", "4")

df = spark.read.csv("../analytics-engine/sales.csv", header=True, inferSchema=True)

# Filter + Group + Aggregate pipeline
result = df.filter(df.sale_amount > 100).groupBy("region").avg("sale_amount")

# Show output table
result.show()

# Print execution plan to inspect the shuffle
result.explain(True)