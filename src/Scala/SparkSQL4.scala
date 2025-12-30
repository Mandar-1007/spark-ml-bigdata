import org.apache.spark.sql.SparkSession

object SparkSQL4 {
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

    // Step 3: Find customer pairs based on the specified conditions
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW T4 AS
        SELECT
            t1.CustID AS C1_ID,
            t2.CustID AS C2_ID,
            t1.Age AS Age1,
            t2.Age AS Age2,
            t1.TotalAmountSpent AS TotalAmount1,
            t2.TotalAmountSpent AS TotalAmount2,
            t1.TotalNumItems AS TotalItemCount1,
            t2.TotalNumItems AS TotalItemCount2
        FROM T3 t1
        JOIN T3 t2 ON t1.CustID != t2.CustID
        WHERE t1.Age < t2.Age
          AND t1.TotalAmountSpent > t2.TotalAmountSpent
          AND t1.TotalNumItems < t2.TotalNumItems
    """)

    // Display the result of T4
    val t4ResultDF = spark.sql("SELECT * FROM T4")
    t4ResultDF.show()

    // Write the DataFrame to a single CSV file
    t4ResultDF.coalesce(1) // Combine all partitions into a single partition
      .write
      .mode("overwrite") // Overwrite the file if it already exists
      .option("header", "true") // Include column names in the output
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/output/SparkSQL4")

    println("Output has been successfully written to a single file in the specified directory.")

    // Stop the Spark session
    spark.stop()
  }
}
