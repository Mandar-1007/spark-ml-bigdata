import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.{DecisionTreeRegressor, LinearRegression, RandomForestRegressor}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, when}

object MLLib {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("EcommercePrediction")
      .master("local[*]")
      .getOrCreate()


    val data = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("file:///C:/Users/Manda/IdeaProjects/Project3/ecommerce_customer_data_large.csv")

    val dataCleaned = data.withColumn("Returns",
      when(col("Returns").isNull, 0).otherwise(col("Returns"))
    )

    val features = Array("Product Price", "Quantity", "Customer Age", "Returns", "Churn")
    val target = "Total Purchase Amount"

    val dataCasted = features.foldLeft(dataCleaned)((df, colName) =>
      df.withColumn(colName, col(colName).cast("Double"))
    ).withColumn(target, col(target).cast("Double"))

    val assembler = new VectorAssembler()
      .setInputCols(features)
      .setOutputCol("features")

    val dataWithFeatures = assembler.transform(dataCasted)
    val finalData = dataWithFeatures.select("features", target)

    // Split the dataset into Trainset (80%) and Testset (20%)
    val Array(trainSet, testSet) = finalData.randomSplit(Array(0.8, 0.2), seed = 42)

    // Show counts for verification
    println(s"Training set count: ${trainSet.count()}")
    println(s"Test set count: ${testSet.count()}")

    val lr = new LinearRegression()
      .setLabelCol(target)
      .setFeaturesCol("features")

    val dt = new DecisionTreeRegressor()
      .setLabelCol(target)
      .setFeaturesCol("features")

    val rf = new RandomForestRegressor()
      .setLabelCol(target)
      .setFeaturesCol("features")

    // Train each model using the trainSet
    val lrModel = lr.fit(trainSet)
    val dtModel = dt.fit(trainSet)
    val rfModel = rf.fit(trainSet)

    // Predictions on the test set
    val lrPredictions = lrModel.transform(testSet)
    val dtPredictions = dtModel.transform(testSet)
    val rfPredictions = rfModel.transform(testSet)

    println("Linear Regression Predictions:")
    lrPredictions.select("features", target, "prediction").show()
    println("Decision Tree Predictions:")
    dtPredictions.select("features", target, "prediction").show()
    println("Random Forest Predictions:")
    rfPredictions.select("features", target, "prediction").show()

    val evaluator = new RegressionEvaluator()
      .setLabelCol(target)
      .setPredictionCol("prediction")
      .setMetricName("rmse")

    // Task Evaluator 1 (RMSE)
    val lrRmse = evaluator.evaluate(lrPredictions)
    val dtRmse = evaluator.evaluate(dtPredictions)
    val rfRmse = evaluator.evaluate(rfPredictions)

    println(s"Linear Regression RMSE: $lrRmse")
    println(s"Decision Tree Regression RMSE: $dtRmse")
    println(s"Random Forest Regression RMSE: $rfRmse")

    // Task Evaluator 2 (MSE)
    evaluator.setMetricName("mse")
    println(s"Mean Squared Error (MSE) on Model 1 test data = ${evaluator.evaluate(lrPredictions)}")
    println(s"Mean Squared Error (MSE) on Model 2 test data = ${evaluator.evaluate(dtPredictions)}")
    println(s"Mean Squared Error (MSE) on Model 3 test data = ${evaluator.evaluate(rfPredictions)}")

    // Task Evaluator 3 (R^2)
    evaluator.setMetricName("r2")
    println(s"R^2 metric on Model 1 test data = ${evaluator.evaluate(lrPredictions)}")
    println(s"R^2 metric on Model 2 test data = ${evaluator.evaluate(dtPredictions)}")
    println(s"R^2 metric on Model 3 test data = ${evaluator.evaluate(rfPredictions)}")

    spark.stop()
  }
}
