import org.apache.spark.sql.SparkSession

object SparkSQL3 {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("PurchaseFilter")
      .master("local[*]")
      .getOrCreate()

    val purchasesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/Purchases.csv")

    val customersDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/Customers.csv")

    // Register the DataFrames as temporary SQL views
    purchasesDF.createOrReplaceTempView("Purchases")
    customersDF.createOrReplaceTempView("Customers")

    // Step 1: Filter Purchases into T1
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW T1 AS
        SELECT * FROM Purchases
        WHERE TransTotal <= 600
    """)

    // Step 2: Group Purchases in T1 by young customers (ages 18-25)
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW T3 AS
        SELECT
            c.ID AS CustID,
            c.Age,
            COUNT(p.TransNumItems) AS TotalNumItems,
            SUM(p.TransTotal) AS TotalAmountSpent
        FROM Customers c
        JOIN T1 p ON c.ID = p.CustID
        WHERE c.Age BETWEEN 18 AND 25
        GROUP BY c.ID, c.Age
        ORDER BY c.Age
    """)

    val t3ResultDF = spark.sql("SELECT * FROM T3")
    t3ResultDF.show()

    // Write the DataFrame to a single CSV file
    t3ResultDF.coalesce(1) // Combine all partitions into a single partition
      .write
      .mode("overwrite") // Overwrite the file if it already exists
      .option("header", "true") // Include column names in the output
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/output/SparkSQL3")

    println("Output has been successfully written to a single file in the specified directory.")

    spark.stop()
  }
}
