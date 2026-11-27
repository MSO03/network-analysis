import subprocess

from pyspark.sql import SparkSession

spark = SparkSession.builder \
        .appName("Testing site") \
        .master("local[*]") \
        .config("spark.ui.port", "4040") \
        .getOrCreate()


result = subprocess.run("ss | sed 's/\s\+/\,/g' > data/ss.csv",shell=True, text=True)

df = spark.read.csv("data/ss.csv",header=True)

df.printSchema()
#print(df.summary().show(vertical=True, truncate=True))
df.show(20)
df.select("Netid").dropDuplicates().show()

df.groupby("Netid").count().show()

#input("Press Enter to stop Spark...")
