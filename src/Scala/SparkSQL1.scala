import org.apache.spark.sql.SparkSession

object SparkSQL1 {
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

    // Perform the SQL query to filter out purchases with TransTotal above 600
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW T1 AS
        SELECT * FROM Purchases
        WHERE TransTotal <= 600
    """)

    // To display the results of T1
    val t1DF = spark.sql("SELECT * FROM T1")

    // Show all records with a large limit
    t1DF.show()

    // Write the DataFrame to a single CSV file
    t1DF.coalesce(1) // Combine all partitions into a single partition
      .write
      .mode("overwrite") // Overwrite the file if it already exists
      .option("header", "true") // Include column names in the output
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/output/SparkSQL1")

    println("Output has been successfully written to a single file in the specified directory.")

    spark.stop()
  }
}
