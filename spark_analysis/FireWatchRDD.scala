import org.apache.spark.storage.StorageLevel

val firewatchDataPath = sys.env.getOrElse(
  "FIREWATCH_DATA",
  "fire_archive_SV-C2_817450.csv"
)

val firewatchRecords = sc.textFile(firewatchDataPath)
  .map(_.split(",", -1))
  .filter(fields => fields.length == 15 && fields(0) != "latitude")
  .flatMap { fields =>
    try {
      Some((
        fields(5),
        fields(6).toInt,
        fields(12).toDouble,
        fields(13),
        fields(0).toDouble,
        fields(1).toDouble
      ))
    } catch {
      case _: NumberFormatException => None
    }
  }
  .filter { case (_, acquisitionTime, frp, daynight, latitude, longitude) =>
    val validTime = acquisitionTime >= 0 &&
      acquisitionTime / 100 <= 23 &&
      acquisitionTime % 100 < 60
    validTime &&
      frp >= 0.0 &&
      latitude >= -90.0 && latitude <= 90.0 &&
      longitude >= -180.0 && longitude <= 180.0 &&
      (daynight == "D" || daynight == "N")
  }
  .persist(StorageLevel.MEMORY_AND_DISK)

println(s"Dataset: $firewatchDataPath")
println(s"RDD partitions: ${firewatchRecords.getNumPartitions}")
println("RDD lineage:")
println(firewatchRecords.toDebugString)

val firewatchValidCount = firewatchRecords.count()
println(s"Valid records: $firewatchValidCount")

val firewatchPreview = firewatchRecords.take(5)
println("First five valid records:")
firewatchPreview.foreach(println)

val firewatchTotalFrp = firewatchRecords.map(_._3).reduce(_ + _)
println(f"Total FRP: $firewatchTotalFrp%.2f MW")

val firewatchDayNightCounts = firewatchRecords
  .map(record => (record._4, 1L))
  .reduceByKey(_ + _)
  .cache()

println("Day/night counts (key-value RDD, reduceByKey):")
firewatchDayNightCounts.collect().sortBy(_._1).foreach(println)

println(
  "Lineage explanation: map/filter/flatMap build a lazy dependency chain; " +
    "reduceByKey adds a shuffle boundary. Actions (count, take, reduce, collect) " +
    "submit jobs, and Spark schedules the lineage as a DAG of stages and tasks."
)

firewatchDayNightCounts.unpersist()
firewatchRecords.unpersist()
