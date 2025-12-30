object Query2 {
  import org.apache.spark.rdd.RDD
  import org.apache.spark.{SparkConf, SparkContext}

  def main(args: Array[String]): Unit = {

    // Spark setup
    val conf = new SparkConf().setAppName("NearbyActivation").setMaster("local[*]")
    val sc = new SparkContext(conf)

    // Helper function to calculate Euclidean distance
    def euclideanDistance(x1: Double, y1: Double, x2: Double, y2: Double): Double = {
      math.sqrt(math.pow(x2 - x1, 2) + math.pow(y2 - y1, 2))
    }

    // Load PEOPLE and ACTIVATED datasets
    val peopleRDD: RDD[(Int, Double, Double)] = sc.textFile("file:///C:/Users/Manda/IdeaProjects/Project3/PEOPLE.csv")
      .filter(line => !line.contains("id")) // Skip header line
      .map(line => {
        val fields = line.split(",")
        (fields(0).toInt, fields(1).toDouble, fields(2).toDouble) // (id, x, y)
      })

    val activatedRDD: RDD[(Int, Double, Double)] = sc.textFile("file:///C:/Users/Manda/IdeaProjects/Project3/ACTIVATED.csv")
      .filter(line => !line.contains("id")) // Skip header line
      .map(line => {
        val fields = line.split(",")
        (fields(0).toInt, fields(1).toDouble, fields(2).toDouble) // (id, x, y)
      })

    // Broadcast ACTIVATED RDD for efficient distance calculation
    val activatedBroadcast = sc.broadcast(activatedRDD.collect())

    // Find unique identifiers of people within 6 units of any activated person, excluding self
    val nearbyPairsRDD: RDD[(Int, Int)] = peopleRDD
      .flatMap { case (personId, x, y) =>
        activatedBroadcast.value.collect {
          case (activatedId, activatedX, activatedY) if euclideanDistance(x, y, activatedX, activatedY) <= 6 && personId != activatedId =>
            (personId, activatedId)
        }
      }
      .distinct() // Remove duplicates

    // Group by person and collect unique activated IDs
    val uniqueNearbyPairsRDD: RDD[(Int, Set[Int])] = nearbyPairsRDD
      .groupByKey()
      .map { case (personId, activatedIds) =>
        (personId, activatedIds.toSet)
      }

    // Print the unique identifiers of people within 6 units of activated people
    uniqueNearbyPairsRDD.collect().foreach { case (nearbyId, activatedIds) =>
      activatedIds.foreach { activatedId =>
        println(s"Person $nearbyId is within 6 units of an activated person $activatedId")
      }
    }

    // Stop the Spark context
    sc.stop()
  }
}