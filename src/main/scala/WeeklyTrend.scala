
import org.apache.spark.sql.SparkSession

object WeeklyTrend {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("UniPulse-WeeklyTrend")
      .master("local[*]")
      .config("spark.mongodb.read.connection.uri", "mongodb://localhost:27018")
      .getOrCreate()

    val daily = spark.read
      .format("mongodb")
      .option("database", "unipulse")
      .option("collection", "course_daily")
      .load()

    daily.printSchema()
    daily.show(5, false)

    daily.createOrReplaceTempView("course_daily")

    spark.sql("""
      SELECT
        course_id,
        FLOOR(day / 7) AS week,
        SUM(total_clicks) AS weekly_clicks,
        AVG(total_clicks) AS avg_daily_clicks
      FROM course_daily
      GROUP BY course_id, FLOOR(day / 7)
      ORDER BY course_id, week
    """).show(false)

    spark.stop()
  }
}
