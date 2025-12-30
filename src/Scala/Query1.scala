object Query1 {
  import org.apache.spark.rdd.RDD
  import org.apache.spark.{SparkConf, SparkContext}

  def main(args: Array[String]): Unit = {

      // Spark setup
      val conf = new SparkConf().setAppName("HandshakeActivation").setMaster("local[*]")
      val sc = new SparkContext(conf)

      // Helper function to calculate Euclidean distance
      def euclideanDistance(x1: Int, y1: Int, x2: Int, y2: Int): Double = {
        math.sqrt(math.pow(x2 - x1, 2) + math.pow(y2 - y1, 2))
      }

      // Load PEOPLE and ACTIVATED datasets
      val peopleRDD: RDD[(Int, Int, Int)] = sc.textFile("file:///C:/Users/Manda/IdeaProjects/Project3/PEOPLE.csv")
        .filter(line => !line.contains("id")) // Skip header line
        .map(line => {
          val fields = line.split(",")
          (fields(0).toInt, fields(1).toInt, fields(2).toInt) // (id, x, y)
        })

      val activatedRDD: RDD[(Int, Int, Int)] = sc.textFile("file:///C:/Users/Manda/IdeaProjects/Project3/ACTIVATED.csv")
        .filter(line => !line.contains("id")) // Skip header line
        .map(line => {
          val fields = line.split(",")
          (fields(0).toInt, fields(1).toInt, fields(2).toInt) // (id, x, y)
      })

      // Broadcast ACTIVATED RDD for efficient distance calculation
      val activatedBroadcast = sc.broadcast(activatedRDD.collect())

      // Find pairs within 6-unit range and not in ACTIVATED
      val handshakePairsRDD: RDD[(Int, Int)] = peopleRDD
        .filter { case (id, x, y) => !activatedBroadcast.value.map(_._1).contains(id) } // Exclude initially activated individuals
        .flatMap { case (id_pj, x_pj, y_pj) =>
          activatedBroadcast.value.flatMap { case (id_ci, x_ci, y_ci) =>
            if (euclideanDistance(x_pj, y_pj, x_ci, y_ci) <= 6) Some((id_pj, id_ci)) else None
          }
        }

      // Collect and print the list of join pairs
      val joinPairs = handshakePairsRDD.collect()
      joinPairs.foreach { case (pi, connect_i) =>
        println(s"Person $pi was activated by Person $connect_i")
      }
  }
}
