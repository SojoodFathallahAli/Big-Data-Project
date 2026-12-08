import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

object DataStreaming1 {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder
      .master("local[4]")
      .appName("UniPulse-SSS1")
      .getOrCreate()

    spark.conf.set("spark.sql.shuffle.partitions", 2)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    //Window and watermark durations
    val windowDuration = "7 days"
    val watermarkDelay = "2 days"

    // JSON format from producer
    val schema = new StructType()
      .add("code_module", StringType)
      .add("code_presentation", StringType)
      .add("id_student", LongType)
      .add("id_site", LongType)
      .add("date", IntegerType)
      .add("sum_click", IntegerType)
      .add("event_timestamp", StringType)

    //Read from Kafka
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "student_activities")
      .option("startingOffsets", "earliest")
      .load()

    // 3) Columns parse + filtering
    val events = raw
      .select(from_json($"value".cast("string"), schema).as("e"))
      .select("e.*")
      .withColumn("event_time", to_timestamp($"event_timestamp"))
      .withColumn("course_id", concat($"code_module", lit("_"), $"code_presentation"))
      .filter($"id_student".isNotNull && $"event_time".isNotNull && $"sum_click" >= 0)

    // Window+ watermark + HyperLogLog
    val stats = events
      .withWatermark("event_time", watermarkDelay)
      .groupBy(window($"event_time", windowDuration), $"course_id")
      .agg(
        sum("sum_click").as("total_clicks"),
        count("*").as("event_count"),
        approx_count_distinct($"id_student", 0.05).as("unique_students_hll")
      )
      .select(
        $"course_id",
        $"window.start".as("window_start"),
        $"window.end".as("window_end"),
        $"total_clicks",
        $"event_count",
        $"unique_students_hll"
      )

    // Print on console
    val query = stats.writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()

    query.awaitTermination()
  }
}
