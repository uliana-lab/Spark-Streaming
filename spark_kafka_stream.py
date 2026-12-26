## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col

def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
   
    spark = (
        SparkSession.builder
        .appName("KafkaSparkLab")      # name of your app
        .master("local[*]")            # run locally w/ all cores
        .config("spark.jars.packages", # add-on that lets Spark read Kafka
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")  # hide most log messages
    print("Spark is running:", spark.version)


    # TODO 3: Define Kafka connection parameters

    kafka_server = "localhost:9092"
    topic = "transactions"
    

    # TODO 4: Read data from Kafka as a streaming DataFrame

    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_server)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")  # include old messages
        .load()
    )
   

    # TODO 5: Inspect the schema of the streaming DataFrame

    df.printSchema()


    # TODO 6: Convert the Kafka message value from bytes to string

    events = df.selectExpr("CAST(value AS STRING) AS value")


    # TODO 7: Apply a simple transformation
  
    # Turn the JSON text into real columns
    schema = "transaction_id STRING, user_id STRING, amount DOUBLE, timestamp STRING"
    parsed = events.select(from_json("value", schema).alias("t")).select("t.*")

    # Keep only transactions above 300
    filtered = parsed.filter(col("amount") > 300)

    # TODO 8: Write the streaming output
   
    query = (
        filtered.writeStream.format("console")
        .option("truncate", False)  # show full messages
        .start()
    )

    # TODO 9: Keep the streaming query running
   
    query.awaitTermination()

    # TODO 10: Gracefully stop the Spark session

    spark.stop()


if __name__ == "__main__":
    main()
