from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudShieldSparkTest") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark Version:", spark.version)

spark.range(1, 6).show()

spark.stop()

print("SPARK TEST SUCCESSFUL")
