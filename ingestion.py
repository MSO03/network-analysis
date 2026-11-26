import subprocess

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Testing site").getOrCreate()
result = subprocess.run("ss | sed 's/\s\+/\,/g' > data/ss.csv",shell=True, text=True)

df = spark.read.csv("data/ss.csv",header=True)

df.printSchema()
print(df.summary().show())


