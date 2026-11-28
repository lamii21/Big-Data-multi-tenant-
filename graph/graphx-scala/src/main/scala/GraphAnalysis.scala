import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col

/**
 * Partie 6 — analyse GraphX (API Scala / RDD) du graphe multi-tenant.
 *
 * Entrée  : tables exportées en Parquet par le notebook GraphFrames
 *           s3a://lake/silver/graph/vertices (vid Long unique, id, tenant_id, type, name)
 *           s3a://lake/silver/graph/edges    (src_vid, dst_vid, relationship, src_tenant, dst_tenant)
 * Calcul  : un Graph(verticesRDD, edgesRDD) PAR TENANT (arêtes internes au tenant uniquement),
 *           puis degrees / inDegrees / outDegrees, connectedComponents et pageRank.
 * Sortie  : s3a://lake/gold/graph_analysis/graphx_metrics/tenant_id=.../ (Parquet)
 *           s3a://lake/gold/graph_analysis/graphx_timings/
 *
 * Lancement (depuis le conteneur jupyter) :
 *   spark-submit --class GraphAnalysis graph/graphx-scala/target/scala-2.12/graphx-analysis_2.12-1.0.0.jar
 */
object GraphAnalysis {

  case class Metric(tenant_id: String, vid: Long, id: String, `type`: String, name: String,
                    degree: Int, in_degree: Int, out_degree: Int, component: Long, pagerank: Double)

  case class Timing(tenant_id: String, step: String, ms: Long)

  def timed[T](timings: scala.collection.mutable.ArrayBuffer[Timing], tenant: String, step: String)(f: => T): T = {
    val t0 = System.nanoTime()
    val r = f
    timings += Timing(tenant, step, (System.nanoTime() - t0) / 1000000)
    r
  }

  def main(args: Array[String]): Unit = {
    val lake = if (args.nonEmpty) args(0) else "s3a://lake"
    val spark = SparkSession.builder.appName("part6-graphx").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val vdf = spark.read.parquet(s"$lake/silver/graph/vertices").cache()
    val edf = spark.read.parquet(s"$lake/silver/graph/edges").cache()
    val tenants = vdf.select("tenant_id").distinct().as[String].collect().sorted
    val timings = scala.collection.mutable.ArrayBuffer[Timing]()
    var all: Seq[DataFrame] = Seq()

    println(s"GraphX ${spark.version} — sommets=${vdf.count()} arêtes=${edf.count()} tenants=${tenants.mkString(",")}")

    for (t <- tenants) {
      val vRDD: RDD[(VertexId, (String, String, String))] = vdf.filter(col("tenant_id") === t)
        .select("vid", "id", "type", "name").rdd
        .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3))))
      // Arêtes internes au tenant : une arête inter-tenant n'appartient à aucun sous-graphe
      val eRDD: RDD[Edge[String]] = edf.filter(col("src_tenant") === t && col("dst_tenant") === t)
        .select("src_vid", "dst_vid", "relationship").rdd
        .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

      val g = timed(timings, t, "build") {
        val gg = Graph(vRDD, eRDD).cache(); gg.vertices.count(); gg.edges.count(); gg
      }
      val degrees = timed(timings, t, "degrees") { val d = g.degrees.cache(); d.count(); d }
      val inDeg = g.inDegrees
      val outDeg = g.outDegrees
      val cc = timed(timings, t, "connectedComponents") { val c = g.connectedComponents().vertices.cache(); c.count(); c }
      val pr = timed(timings, t, "pageRank") { val p = g.pageRank(0.0001).vertices.cache(); p.count(); p }

      // Jointures externes : un sommet isolé n'apparaît pas dans g.degrees (degré 0)
      val metrics = g.vertices
        .leftOuterJoin(degrees).leftOuterJoin(inDeg).leftOuterJoin(outDeg)
        .join(cc).join(pr)
        .map { case (vid, (((((attr, d), i), o), comp), rank)) =>
          Metric(t, vid, attr._1, attr._2, attr._3, d.getOrElse(0), i.getOrElse(0), o.getOrElse(0), comp, rank)
        }.toDF()
      all :+= metrics

      val nComp = cc.map(_._2).distinct().count()
      val sizes = cc.map(x => (x._2, 1)).reduceByKey(_ + _).map(_._2).collect().sorted.reverse
      println(s"\n=== Tenant $t : ${g.vertices.count()} sommets, ${g.edges.count()} arêtes internes")
      println(s"composantes connexes : $nComp — tailles : ${sizes.mkString(", ")}")
      println("top 5 PageRank :")
      metrics.orderBy(col("pagerank").desc).select("id", "type", "name", "degree", "pagerank")
        .show(5, truncate = false)
      println("top 3 degrés :")
      metrics.orderBy(col("degree").desc, col("id")).select("id", "type", "degree", "in_degree", "out_degree")
        .show(3, truncate = false)
      g.unpersist(); degrees.unpersist(); cc.unpersist(); pr.unpersist()
    }

    val result = all.reduce(_ unionByName _)
    result.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$lake/gold/graph_analysis/graphx_metrics")
    timings.toSeq.toDF().write.mode("overwrite").parquet(s"$lake/gold/graph_analysis/graphx_timings")
    println("\nTemps GraphX (ms) :")
    timings.foreach(x => println(f"TIMING ${x.tenant_id} ${x.step}%-20s ${x.ms}%6d"))
    spark.stop()
  }
}
