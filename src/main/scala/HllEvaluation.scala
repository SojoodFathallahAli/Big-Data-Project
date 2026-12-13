import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._

object HllEvaluation {

  // Measure time in seconds
  def timed[T](block: => T): (T, Double) = {
    val t0 = System.nanoTime()
    val result = block
    (result, (System.nanoTime() - t0) / 1e9)
  }

  def avgTime(query: DataFrame): (Array[Row], Double) = {
    query.collect()
    val runs = (1 to 3).map(_ => timed(query.collect()))
    (runs.last._1, runs.map(_._2).sum / runs.size)
  }

  def hllBytes(rsd: Double): Long = {
    val p = math.ceil(2.0 * math.log(1.106 / rsd) / math.log(2.0)).toInt
    val registers = 1L << p
    (registers / 10 + 1) * 8
  }

  def main(args: Array[String]): Unit = {
    java.util.Locale.setDefault(java.util.Locale.US)
    val spark = SparkSession.builder
      .master("local[4]")
      .appName("UniPulse-HLL-Evaluation")
      .getOrCreate()

    spark.conf.set("spark.sql.shuffle.partitions", 8)
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/processed/cleaned_studentVle.csv")
      .withColumn("course_id", concat($"code_module", lit("_"), $"code_presentation"))
      .withColumn("week", floor($"date" / 7))
      .select("course_id", "week", "id_student")
      .cache()

    println(s"Total rows: ${df.count()}")

    // Accurate count
    val exactQuery = df.groupBy("course_id", "week")
      .agg(countDistinct($"id_student").as("exact"))

    val (exactRows, exactTime) = avgTime(exactQuery)
    val exact: Map[(String, Long), Long] =
      exactRows.map(r => ((r.getString(0), r.getLong(1)), r.getLong(2))).toMap
    val maxExact = exact.values.max

    println("\n========== HLL EVALUATION (per course per week) ==========")
    println("method        | groups | avg_error_% | max_error_% | avg_time_s | memory_bytes_per_group")
    println(s"exact         | ${exact.size}    | 0.00        | 0.00        | ${"%.2f".format(exactTime)}       | >= ${maxExact * 8} (largest group, lower bound)")

    for (rsd <- Seq(0.1, 0.05, 0.01)) {
      val approxQuery = df.groupBy("course_id", "week")
        .agg(approx_count_distinct($"id_student", rsd).as("approx"))

      val (rows, secs) = avgTime(approxQuery)

      val errors = rows.map { r =>
        val e = exact((r.getString(0), r.getLong(1)))
        math.abs(r.getLong(2) - e).toDouble / e * 100
      }

      val avgErr = errors.sum / errors.length
      val maxErr = errors.max

      println(s"hll rsd=$rsd".padTo(14, ' ') +
        s"| ${errors.length}    | ${"%.2f".format(avgErr)}        | ${"%.2f".format(maxErr)}        | ${"%.2f".format(secs)}       | ~${hllBytes(rsd)}")
    }

    println("==========================================================")
    Thread.sleep(600000)
    spark.stop()
  }
}