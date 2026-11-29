import subprocess

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract

new_columns = [
        "NetId",
        "State",
        "Recv_Q",
        "Send_Q",
        "Local_Address",
        "Local_Port",
        "Peer_Address",
        "Peer_Port",
        "Process"
]

ps_columns = [
        "PID",
        "PPID",
        "User",
        "Command"
]
spark = SparkSession.builder \
        .appName("Testing site") \
        .master("local[*]") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()


subprocess.run("ss -Hp| sed 's/\s\+/;/g' > data/ss.csv",shell=True, text=True)
subprocess.run("ps --no-headers -e -o pid,ppid,user,comm | sed 's/\s\+/;/2g' > data/ps.csv",shell=True, text=True)

ssRaw = (
    spark.read.option("delimiter",";")
    .csv("data/ss.csv",header=False)
    .drop("_c9") 
    .toDF(*new_columns)
    )

psRaw = (
    spark.read.option("delimiter",";")
    .csv("data/ps.csv",header=False)
    )

ssTransformed = ssRaw.withColumn(
       "PID",
       regexp_extract(
           col("Process"),'pid=(\d+)',1)
       )
psTransformed = psRaw.toDF(*ps_columns)

result = psTransformed.join(ssTransformed, how="inner", on="PID")

result.show(result.count(),truncate=False)



#ssTransformed.printSchema()
#ssTransformed.show(vertical=True,truncate=False)
#ssTransformed.select("Process","Pid").show()


