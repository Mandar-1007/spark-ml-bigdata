object Query3 {
  import org.apache.spark.rdd.RDD
  import org.apache.spark.{SparkConf, SparkContext}

  def main(args: Array[String]): Unit = {

    // Spark setup
    val conf = new SparkConf().setAppName("NearbyActivatedCount").setMaster("local[*]")
    val sc = new SparkContext(conf)

    // Helper function to calculate Euclidean distance
    def euclideanDistance(x1: Double, y1: Double, x2: Double, y2: Double): Double = {
      math.sqrt(math.pow(x2 - x1, 2) + math.pow(y2 - y1, 2))
    }

    // Load PEOPLE_WITH_HANDSHAKE_INFO dataset
    val peopleRDD: RDD[(Int, Double, Double, String)] = sc.textFile("file:///C:/Users/Manda/IdeaProjects/Project3/PEOPLE_WITH_HANDSHAKE_INFO.csv")
      .filter(line => !line.contains("id")) // Skip header line
      .map(line => {
        val fields = line.split(",")
        (fields(0).toInt, fields(1).toDouble, fields(2).toDouble, fields(6).trim) // (id, x, y, HANDSHAKE)
      })

    // Filter activated individuals (HANDSHAKE = "yes")
    val activatedRDD: RDD[(Int, Double, Double)] = peopleRDD
      .filter { case (_, _, _, handshake) => handshake == "yes" }
      .map { case (id, x, y, _) => (id, x, y) }

    // Broadcast activated individuals for efficient distance calculation
    val activatedBroadcast = sc.broadcast(activatedRDD.collect())

    // Count how many individuals are within a 6-unit range of each activated person
    val nearbyCountsRDD: RDD[(Int, (Int, List[Int]))] = peopleRDD
      .filter { case (_, _, _, handshake) => handshake != "yes" } // Exclude activated individuals
      .flatMap { case (personId, x, y, _) =>
        activatedBroadcast.value.collect {
          case (activatedId, activatedX, activatedY) if euclideanDistance(x, y, activatedX, activatedY) <= 6 =>
            (activatedId, (1, List(personId))) // Pair (activatedId, (count=1, List of personId))
        }
      }
      .reduceByKey { case ((count1, ids1), (count2, ids2)) =>
        (count1 + count2, ids1 ++ ids2) // Sum counts and concatenate lists of IDs
      }

    // Collect and filter results to ensure no self-counting
    val results = nearbyCountsRDD.collect().filter { case (_, (count, _)) => count > 0 }

    // Print the counts of close contacts for each activated individual along with their IDs
    if (results.isEmpty) {
      println("No close contacts found within 6 units.")
    } else {
      results.foreach { case (activatedId, (count, nearbyIds)) =>
        println(s"Person $activatedId has $count close contact(s) within 6 units. Close contacts: ${nearbyIds.mkString(", ")}")
      }
    }

    // Stop the Spark context
    sc.stop()
  }
}
