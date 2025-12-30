import org.apache.spark.ml.feature.{StringIndexer, OneHotEncoder, VectorAssembler}
import org.apache.spark.ml.regression.{LinearRegression, DecisionTreeRegressor, RandomForestRegressor}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, when}
import org.apache.spark.ml.evaluation.RegressionEvaluator

object MLLib2 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("EcommerceRegression")
      .master("local[*]")
      .getOrCreate()

    val data = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/ecommerce_customer_data_large.csv")

    val target = "Total Purchase Amount"
    val numericalFeatures = Array("Product Price", "Quantity", "Customer Age", "Returns", "Churn")
    val categoricalFeatures = Array("Gender", "Product Category", "Payment Method")

    // Replace missing values in "Returns" with 0
    val dataWithReturns = data.withColumn(
      "Returns", when(col("Returns").isNull, 0).otherwise(col("Returns"))
    )

    // Cast numerical columns to Double
    val dataCasted = numericalFeatures.foldLeft(dataWithReturns)((df, colName) =>
      df.withColumn(colName, col(colName).cast("Double"))
    ).withColumn(target, col(target).cast("Double"))

    // Apply StringIndexer for categorical columns
    var indexedData = dataCasted
    categoricalFeatures.foreach { colName =>
      val indexer = new StringIndexer()
        .setInputCol(colName)
        .setOutputCol(s"${colName}Index")
        .fit(dataCasted)
      indexedData = indexer.transform(indexedData)
    }

    // Apply OneHotEncoder for each indexed column
    var encodedData = indexedData
    categoricalFeatures.foreach { colName =>
      val encoder = new OneHotEncoder()
        .setInputCol(s"${colName}Index")
        .setOutputCol(s"${colName}Encoded")

      // Fit the encoder and transform the data
      val encoderModel = encoder.fit(encodedData)
      encodedData = encoderModel.transform(encodedData) // Use encoderModel for transformation
    }

    // Assemble features into a single vector, including encoded categorical features
    val assembler = new VectorAssembler()
      .setInputCols(numericalFeatures ++ categoricalFeatures.map(_ + "Encoded"))
      .setOutputCol("features")

    val finalData = assembler.transform(encodedData).select("features", target)

    // Split dataset into training and testing sets
    val Array(trainSet, testSet) = finalData.randomSplit(Array(0.8, 0.2), seed = 42)

    // Define regression models
    val lr = new LinearRegression().setLabelCol(target).setFeaturesCol("features")
    val dt = new DecisionTreeRegressor().setLabelCol(target).setFeaturesCol("features")
    val rf = new RandomForestRegressor().setLabelCol(target).setFeaturesCol("features")

    // Train models
    val lrModel = lr.fit(trainSet)
    val dtModel = dt.fit(trainSet)
    val rfModel = rf.fit(trainSet)

    // Make predictions on the test set
    val lrPredictions = lrModel.transform(testSet)
    val dtPredictions = dtModel.transform(testSet)
    val rfPredictions = rfModel.transform(testSet)

    // Show predictions
    println("Linear Regression Predictions:")
    lrPredictions.select("features", target, "prediction").show()
    println("Decision Tree Predictions:")
    dtPredictions.select("features", target, "prediction").show()
    println("Random Forest Predictions:")
    rfPredictions.select("features", target, "prediction").show()

    // Evaluate models
    val evaluator = new RegressionEvaluator()
      .setLabelCol(target)
      .setPredictionCol("prediction")

    // RMSE
    evaluator.setMetricName("rmse")
    println(s"Linear Regression RMSE: ${evaluator.evaluate(lrPredictions)}")
    println(s"Decision Tree RMSE: ${evaluator.evaluate(dtPredictions)}")
    println(s"Random Forest RMSE: ${evaluator.evaluate(rfPredictions)}")

    // MSE
    evaluator.setMetricName("mse")
    println(s"Linear Regression MSE: ${evaluator.evaluate(lrPredictions)}")
    println(s"Decision Tree MSE: ${evaluator.evaluate(dtPredictions)}")
    println(s"Random Forest MSE: ${evaluator.evaluate(rfPredictions)}")

    // R^2
    evaluator.setMetricName("r2")
    println(s"Linear Regression R^2: ${evaluator.evaluate(lrPredictions)}")
    println(s"Decision Tree R^2: ${evaluator.evaluate(dtPredictions)}")
    println(s"Random Forest R^2: ${evaluator.evaluate(rfPredictions)}")

    spark.stop()
  }
}
