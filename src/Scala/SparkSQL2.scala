import org.apache.spark.sql.SparkSession

object SparkSQL2 {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("PurchaseFilter")
      .master("local[*]")
      .getOrCreate()

    val purchasesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/Purchases.csv")

    // Register the DataFrame as a temporary SQL view
    purchasesDF.createOrReplaceTempView("Purchases")

    // Step 1: Filter Purchases into T1
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW T1 AS
        SELECT * FROM Purchases
        WHERE TransTotal <= 600
    """)

    // Step 2: Group and aggregate results
    val resultDF = spark.sql("""
        SELECT
            TransNumItems,
            MIN(TransTotal) AS MinAmount,
            MAX(TransTotal) AS MaxAmount,
            percentile_approx(TransTotal, 0.5) AS MedianAmount
        FROM T1
        GROUP BY TransNumItems
        ORDER BY TransNumItems
    """)

    resultDF.show()

    // Write the DataFrame to a single CSV file
    resultDF.coalesce(1) // Combine all partitions into a single partition
      .write
      .mode("overwrite") // Overwrite the file if it already exists
      .option("header", "true") // Include column names in the output
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/output/SparkSQL2")

    println("Output has been successfully written to a single file in the specified directory.")

    spark.stop()
  }
}
