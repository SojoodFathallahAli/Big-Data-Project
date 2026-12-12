import org.apache.spark.sql.SparkSession

object ReadWindowStats {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("UniPulse-ReadWindowStats")
      .master("local[*]")
      .config("spark.mongodb.read.connection.uri", "mongodb://localhost:27018")
      .getOrCreate()

    val df = spark.read
      .format("mongodb")
      .option("database", "unipulse")
      .option("collection", "window_stats")
      .load()

    df.printSchema()
    df.show(false)

    df.createOrReplaceTempView("window_stats")
    // one

    spark.sql("""
      SELECT course_id, SUM(total_clicks) AS total_clicks
      FROM window_stats
      GROUP BY course_id
      ORDER BY total_clicks DESC
    """).show()

    /*
    spark.sql("""
      SELECT course_id, window_start, total_clicks,
             LAG(total_clicks) OVER (PARTITION BY course_id ORDER BY window_start) AS prev_clicks
      FROM window_stats
      ORDER BY course_id, window_start
    """).show()*/


    spark.sql("""
      WITH with_prev AS (
        SELECT course_id, window_start, total_clicks,
               LAG(total_clicks) OVER (PARTITION BY course_id ORDER BY window_start) AS prev_clicks
        FROM window_stats
      )
      SELECT course_id, window_start, total_clicks, prev_clicks,
             ROUND((total_clicks - prev_clicks) / prev_clicks * 100, 1) AS change_pct
      FROM with_prev
      ORDER BY course_id, window_start
    """).show()

    val declineThreshold = -5.0

    spark.sql(s"""
      WITH with_prev AS (
        SELECT course_id, window_start, total_clicks,
               LAG(total_clicks) OVER (PARTITION BY course_id ORDER BY window_start) AS prev_clicks
        FROM window_stats
      ),
      with_change AS (
        SELECT course_id, window_start, total_clicks, prev_clicks,
               ROUND((total_clicks - prev_clicks) / prev_clicks * 100, 1) AS change_pct
        FROM with_prev
      )
      SELECT *
      FROM with_change
      WHERE change_pct < $declineThreshold
      ORDER BY change_pct
    """).show()

    spark.stop()
  }
}