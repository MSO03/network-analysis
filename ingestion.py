import subprocess

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract

spark = SparkSession.builder \
        .appName("Testing site") \
        .master("local[*]") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()


subprocess.run("ss -p| sed 's/\s\+/\,/g' > data/ss.csv",shell=True, text=True)
ssRaw = spark.read.csv("data/ss.csv",header=True)

ssTransformed = ssRaw.withColumn(
        "Pid",
        regexp_extract(
            col("Process"),'pid=(\d+)',0)
        )
ssTransformed.printSchema()
ssTransformed.show(vertical=True,truncate=False)
ssTransformed.select("Process","Pid").show()



