// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

package dqstream.compare

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.security.MessageDigest
import java.time.Instant
import java.util.Properties
import java.util.concurrent.{ConcurrentHashMap, Executors}

import scala.collection.mutable
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future}

import com.amazon.deequ.VerificationSuite
import com.amazon.deequ.analyzers._
import com.amazon.deequ.checks.{Check, CheckLevel, CheckStatus}
import com.amazon.deequ.metrics.DoubleMetric
import com.fasterxml.jackson.core.{JsonFactory, JsonProcessingException, JsonToken}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.json4s._
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods.{compact, parse}

/** Makes Deequ check a Kafka topic in windows of time and publish results in DQStream's format.
  *
  * Deequ checks a table and knows no windows. Spark reads the topic in micro-batches, and this
  * program keeps track of the windows of each partition: a window is complete once its partition
  * holds a record of a later one, as in DQStream.
  *
  * It works in one of two ways, both from Deequ's documentation:
  *  - `rows`: the rows of a window are kept, and verified once the window is complete.
  *  - `states`: every micro-batch is verified as it comes, and the states of the metrics are
  *    added up ("stateful metrics computation").
  */
object Adapter {

  /** A window of a partition: the partition, and the start of the window divided by its length. */
  private type Key = (Int, Long)

  /** What a result says about its window besides the metrics. */
  private case class Span(
      first: Long, last: Long, records: Long, malformed: Long, start: Long, end: Long) {
    def merge(other: Span): Span = Span(
      first.min(other.first), last.max(other.last), records + other.records,
      malformed + other.malformed, start.min(other.start), end.max(other.end))
  }

  /** Looks at the types and names of a payload while Jackson reads it once. */
  private object Look {
    private val factory = new JsonFactory()

    /** Per field 1 for the right type, 0 for another, null for no value; at last 1 if no name is
      * missing or unexpected. Null for what is no JSON. */
    def apply(value: Array[Byte], fields: Seq[(String, Boolean)], required: Set[String])
      : Array[Integer] = {
      val found = new Array[Integer](fields.length + 1)
      found(fields.length) = 0
      val parser = factory.createParser(value)
      try {
        if (parser.nextToken() == JsonToken.START_OBJECT) {
          while (parser.nextToken() == JsonToken.FIELD_NAME) {
            val payload = parser.getCurrentName == "payload"
            if (parser.nextToken() == JsonToken.START_OBJECT && payload) {
              val names = mutable.Set[String]()
              while (parser.nextToken() == JsonToken.FIELD_NAME) {
                val name = parser.getCurrentName
                names += name
                val token = parser.nextToken()
                val at = fields.indexWhere(_._1 == name)
                if (at >= 0) {
                  val right =
                    if (fields(at)._2) token == JsonToken.VALUE_STRING else token.isNumeric
                  found(at) = if (token == JsonToken.VALUE_NULL) null else if (right) 1 else 0
                }
                parser.skipChildren()
              }
              found(fields.length) = if (names == required) 1 else 0
            } else {
              parser.skipChildren()
            }
          }
        }
        found
      } catch {
        case _: JsonProcessingException => null
      } finally {
        parser.close()
      }
    }
  }

  /** One of our checks on one field. */
  private case class Wanted(field: String, kind: String, config: Map[String, Any]) {
    def number(name: String): Double = config(name) match {
      case value: Number => value.doubleValue
      case value => sys.error(s"$name is not a number: $value")
    }
  }

  /** What a check found in a window. */
  private case class Verdict(status: String, observed: Option[Double], threshold: Option[Double])

  /** States of metrics in memory. Deequ's own store keeps the frequencies of a column as a query
    * over all micro-batches so far; here they are worked out and kept as rows. */
  private class States(spark: SparkSession) extends StateLoader with StatePersister {
    private val states = new ConcurrentHashMap[Analyzer[_, _], State[_]]()

    override def load[S <: State[_]](analyzer: Analyzer[S, _]): Option[S] =
      Option(states.get(analyzer).asInstanceOf[S])

    override def persist[S <: State[_]](analyzer: Analyzer[S, _], state: S): Unit = {
      val kept: State[_] = state match {
        case FrequenciesAndNumRows(frequencies, rows, column) =>
          val local = spark.createDataFrame(frequencies.collectAsList(), frequencies.schema)
          FrequenciesAndNumRows(local, rows, column)
        case other => other
      }
      states.put(analyzer, kept)
    }
  }

  def main(args: Array[String]): Unit = {
    implicit val formats: Formats = DefaultFormats
    val work = parse(new String(Files.readAllBytes(Paths.get(args(0))), UTF_8))
    def text(name: String): String = (work \ name).extract[String]
    val cores = (work \ "cores").extract[Int]
    val length = (work \ "window_ms").extract[Long]
    val fields = (work \ "fields").children.map { field =>
      ((field \ "name").extract[String], (field \ "text").extract[Boolean])
    }
    val names = (work \ "object" \ "checks").children.headOption
      .map(check => (check \ "config" \ "required").extract[Set[String]])
    val wanted = (for {
      field <- (work \ "fields").children
      check <- (field \ "checks").children
    } yield Wanted(
      (field \ "name").extract[String],
      (check \ "kind").extract[String],
      (check \ "config").extract[Map[String, Any]])) ++
      (work \ "object" \ "checks").children.map(check => Wanted(
        (work \ "object" \ "target").extract[String],
        (check \ "kind").extract[String],
        (check \ "config").extract[Map[String, Any]]))

    val spark = SparkSession.builder()
      .master(s"local[$cores]")
      .config("spark.ui.enabled", "false")
      // As many as there are cores, not the 200 meant for a cluster.
      .config("spark.sql.shuffle.partitions", cores.toString)
      .config("spark.default.parallelism", cores.toString)
      // Replanning a query of a few thousand groups costs more than it saves.
      .config("spark.sql.adaptive.enabled", "false")
      // Room for the code of every query; the default drops some between two windows.
      .config("spark.sql.codegen.cache.maxEntries", "1000")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // What only the older checks need is left out if they are not asked for.
    val valued = wanted.filter(one => !Set("value_type", "schema_drift")(one.kind)).map(_.field).toSet
    val typed = fields.filter { case (name, _) => valued(name) }
    val drifting = wanted.filter(_.kind == "schema_drift").map(_.field)

    // Only what is checked is parsed.
    val payload = StructType(typed.map { case (name, isText) =>
      StructField(name, if (isText) StringType else DoubleType)
    })
    val records = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", text("brokers"))
      .option("subscribe", text("input"))
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", sys.env.getOrElse("DEEQU_MOST_PER_BATCH", "1000000"))
      .load()

    // For the schema checks: whether each value has the right type, and all names are right.
    // Deequ's own check of types reads a text such as "5" as a number, and it has none of names.
    val look = names.map { required =>
      udf((value: Array[Byte]) => Look(value, fields, required)).asNondeterministic()
    }
    // The checked fields, and where and when a record was written.
    def read(table: DataFrame): DataFrame = table
      .select(
        Seq(col("partition"), col("offset"), unix_millis(col("timestamp")).as("at")) ++
          (if (typed.isEmpty) None else Some(
            from_json(col("value").cast(StringType), new StructType().add("payload", payload))
              .as("record"))) ++
          look.map(_(col("value")).as("seen")): _*)
      .select(
        col("partition") +: col("offset") +: col("at") +:
          floor(col("at") / length).as("slot") +:
          concat_ws("/", col("partition"), floor(col("at") / length)).as("window") +:
          col(if (typed.isEmpty) "seen" else "record").isNotNull.as("readable") +:
          (typed.map { case (name, _) => col(s"record.payload.$name").as(name) } ++
            look.toSeq.flatMap(_ => (fields.map(_._1 + "_right") ++ drifting).zipWithIndex
              .map { case (name, at) => col("seen")(at).as(name) })): _*)

    val publisher = new Publisher(text("brokers"), text("results"), text("pipeline"), text("input"))
    val way = sys.env.getOrElse("DEEQU_WAY", "rows")
    warmUp(spark, read, new Windows(spark, wanted, cores, publisher.dry, way), length)
    val windows = new Windows(spark, wanted, cores, publisher, way)
    read(records).writeStream
      .option("checkpointLocation", Files.createTempDirectory(Paths.get("/dev/shm"), "deequ").toString)
      .trigger(Trigger.ProcessingTime(sys.env.getOrElse("DEEQU_TRIGGER_MS", "1000").toLong))
      .foreachBatch((batch: DataFrame, _: Long) => windows.take(batch))
      .start()
      .awaitTermination()
  }

  /** Checks windows of made-up records for a while, without results. Until Java has compiled what
    * runs often, Spark is many times slower and falls behind any load. */
  private def warmUp(
      spark: SparkSession, read: DataFrame => DataFrame, windows: Windows, length: Long): Unit = {
    val seconds = sys.env.getOrElse("DEEQU_WARM_UP_SECONDS", "60").toLong
    val end = System.nanoTime() + seconds * 1000000000L
    var batch = 0L
    while (System.nanoTime() < end) {
      windows.take(read(spark.range(batch * 3000, (batch + 1) * 3000).select(
        (col("id") % 3).cast(IntegerType).as("partition"),
        col("id").as("offset"),
        timestamp_millis(lit(batch * length / 2) + col("id") % (length / 2)).as("timestamp"),
        format_string(
          """{"payload":{"amount":%s.25,"price":%s.25,"currency":"standard","segment":"standard"}}""",
          col("id") % 500, col("id") % 500).cast(BinaryType).as("value"))))
      batch += 1
    }
    println(s"warmed up with $batch micro-batches")
  }

  /** Follows the windows of every partition through the micro-batches. */
  private class Windows(
      spark: SparkSession, wanted: Seq[Wanted], cores: Int, publisher: Publisher, way: String) {
    require(Set("rows", "states")(way), s"unknown way: $way")

    private val open = mutable.Map[Key, Span]()
    /** `rows`: the micro-batches with rows of an open window. */
    private var kept = Vector[(DataFrame, Set[Key])]()
    /** `states`: per open window its states and what the checks found so far. */
    private val states = mutable.Map[Key, States]()
    private val found = mutable.Map[Key, Seq[(Wanted, Verdict)]]()

    // Spark runs the jobs of one thread one after the other.
    private implicit val pool: ExecutionContext =
      ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(cores))

    def take(batch: DataFrame): Unit = {
      batch.persist(StorageLevel.MEMORY_ONLY)
      val spans = batch.groupBy("partition", "slot")
        .agg(min("offset"), max("offset"), count(lit(1)),
          sum(when(col("readable"), 0L).otherwise(1L)), min("at"), max("at"))
        .collect()
        .map { row =>
          (row.getInt(0), row.getLong(1)) -> Span(row.getLong(2), row.getLong(3), row.getLong(4),
            row.getLong(5), row.getLong(6), row.getLong(7))
        }
      for ((key, span) <- spans) open(key) = open.get(key).fold(span)(_.merge(span))
      val latest = open.keys.groupBy(_._1).map { case (lane, keys) => lane -> keys.map(_._2).max }
      val complete = open.keys.filter(key => key._2 < latest(key._1)).toSeq.sorted

      if (way == "rows") {
        kept :+= (batch, spans.map(_._1).toSet)
        if (complete.nonEmpty) {
          val done = complete.toSet
          val rows = kept.filter(_._2.exists(done)).map(_._1).reduce(_ union _)
          found ++= verify(rows, complete, None)
        }
      } else if (spans.nonEmpty) {
        found ++= verify(batch, spans.map(_._1).toSeq, Some(states))
      }

      for (key <- complete) {
        publisher.send(key._1, open(key), found(key))
        open -= key
        found -= key
        states -= key
      }
      publisher.flush()

      if (way == "rows") {
        val (needed, unneeded) = kept.partition(_._2.exists(open.contains))
        unneeded.foreach(_._1.unpersist())
        kept = needed
      } else {
        batch.unpersist()
      }
      ()
    }

    /** Has Deequ verify our checks on some windows of a table. */
    private def verify(
        table: DataFrame, keys: Seq[Key], add: Option[mutable.Map[Key, States]])
      : Map[Key, Seq[(Wanted, Verdict)]] = {
      // What one pass over a window answers is asked in one go. Duplicates need a pass for each
      // field: Deequ runs those one by one, here they run side by side.
      val (grouped, scanned) = wanted.partition(_.kind == "duplicate_ratio")
      val runs = keys.flatMap { key =>
        // The window is compared as text because Spark then keeps its value out of the code it
        // compiles, and does not compile the same query again for every window.
        val data = table.filter(col("window") === s"${key._1}/${key._2}" && col("readable"))
        val states = add.map(_.getOrElseUpdate(key, new States(spark)))
        (scanned +: grouped.map(Seq(_))).filter(_.nonEmpty)
          .map(asked => Future(run(data, asked, states).map(key -> _)))
      }
      val results = Await.result(Future.sequence(runs), Duration.Inf).flatten
      results.groupBy(_._1).map { case (key, verdicts) => key -> verdicts.map(_._2) }
    }

    /** One run of Deequ on one window. */
    private def run(data: DataFrame, asked: Seq[Wanted], states: Option[States])
      : Seq[(Wanted, Verdict)] = {
      val checks = asked.map(one => one -> Adapter.check(one))
      val suite = VerificationSuite().onData(data).addChecks(checks.map(_._2))
      states.foreach(store => suite.aggregateWith(store).saveStatesWith(store))
      val result = suite.run()
      checks.map { case (one, check) =>
        val outcome = result.checkResults(check)
        val metrics = outcome.constraintResults.flatMap(_.metric).collect {
          case metric: DoubleMetric => metric.value
        }
        val threshold = one.kind match {
          case "null_ratio" => Some(one.number("max_null_ratio"))
          case "duplicate_ratio" => Some(one.number("max_duplicate_ratio"))
          case "text_pattern" => Some(one.number("max_invalid_ratio"))
          case "value_type" | "schema_drift" => Some(one.number("max_violation_ratio"))
          case _ => None
        }
        val verdict =
          if (metrics.isEmpty || metrics.exists(_.isFailure)) Verdict("error", None, threshold)
          else Verdict(
            if (outcome.status == CheckStatus.Success) "passed" else "failed",
            // Deequ measures the share that is right, we report the share that is not.
            threshold.map(_ => 1.0 - metrics.head.get), threshold)
        (one, verdict)
      }
    }
  }

  /** One of our checks in the words of Deequ. */
  private def check(one: Wanted): Check = {
    val empty = Check(CheckLevel.Error, s"${one.field}/${one.kind}")
    val column = one.field
    one.kind match {
      case "null_ratio" =>
        val most = one.number("max_null_ratio")
        empty.hasCompleteness(column, 1.0 - _ <= most)
      case "duplicate_ratio" =>
        val most = one.number("max_duplicate_ratio")
        // Leaves null out, as we do.
        empty.hasDistinctness(Seq(column), 1.0 - _ <= most)
      case "text_pattern" =>
        val most = one.number("max_invalid_ratio")
        val (least, longest) = (one.number("min_length").toInt, one.number("max_length").toInt)
        // The whole value has to match, and the length is counted in characters. Deequ divides by
        // all rows, null included, which the filter leaves out.
        val pattern = s"""\\A(?=(?s:.{$least,$longest})\\z)(?:${one.config("pattern")})\\z""".r
        empty.hasPattern(column, pattern, 1.0 - _ <= most)
          .where(s"$column IS NOT NULL")
      case "value_type" | "schema_drift" =>
        val most = one.number("max_violation_ratio")
        // The column says whether the record is right; null where there is no value to look at.
        val right = if (one.kind == "value_type") s"${column}_right" else column
        empty.satisfies(s"$right = 1", s"$column/${one.kind}", 1.0 - (_: Double) <= most)
          .where(s"$right IS NOT NULL")
      case "numeric_statistics" =>
        def within(statistic: String): Double => Boolean = {
          val low = one.config.get(s"${statistic}_lower").map(_ => one.number(s"${statistic}_lower"))
          val high = one.config.get(s"${statistic}_upper").map(_ => one.number(s"${statistic}_upper"))
          value => low.forall(value >= _) && high.forall(value <= _)
        }
        // Only the statistics that have a limit.
        val has = Set("minimum", "maximum", "mean", "sum", "standard_deviation")
          .filter(name => one.config.keys.exists(_.startsWith(s"${name}_")))
        var check: Check = empty
        if (has("minimum")) check = check.hasMin(column, within("minimum"))
        if (has("maximum")) check = check.hasMax(column, within("maximum"))
        if (has("mean")) check = check.hasMean(column, within("mean"))
        if (has("sum")) check = check.hasSum(column, within("sum"))
        if (has("standard_deviation")) {
          check = check.hasStandardDeviation(column, within("standard_deviation"))
        }
        check
      case other => sys.error(s"unknown check $other")
    }
  }

  /** Writes results as `docs/contracts.md` describes them. */
  private class Publisher(brokers: String, topic: String, pipeline: String, stream: String) {
    private lazy val producer = {
      val settings = new Properties()
      settings.put("bootstrap.servers", brokers)
      settings.put("enable.idempotence", "true")
      new KafkaProducer[String, String](settings, new StringSerializer, new StringSerializer)
    }

    /** One that publishes nothing. */
    def dry: Publisher = new Publisher(brokers, topic, pipeline, stream) {
      override def send(lane: Int, span: Span, verdicts: Seq[(Wanted, Verdict)]): Unit = ()
      override def flush(): Unit = ()
    }

    def send(lane: Int, span: Span, verdicts: Seq[(Wanted, Verdict)]): Unit =
      for ((one, verdict) <- verdicts) {
        val name = Seq("dqstream.result.v1", pipeline, stream, lane.toString, span.first.toString,
          span.last.toString, one.field, one.kind).mkString("\u001f")
        val id = MessageDigest.getInstance("SHA-256").digest(name.getBytes(UTF_8))
          .map("%02x".format(_)).mkString
        val result: JObject =
          ("schema_version" -> 1) ~ ("id" -> id) ~ ("pipeline" -> pipeline) ~
          ("window" ->
            ("stream" -> stream) ~ ("lane" -> lane) ~
            ("first_position" -> span.first.toString) ~ ("last_position" -> span.last.toString) ~
            ("record_count" -> span.records) ~
            ("start_time" -> Instant.ofEpochMilli(span.start).toString) ~
            ("end_time" -> Instant.ofEpochMilli(span.end).toString) ~
            ("close_reason" -> "duration")) ~
          ("target" -> one.field) ~
          ("check" -> ("name" -> one.kind) ~ ("kind" -> one.kind)) ~
          ("status" -> verdict.status) ~
          ("severity" -> Map("passed" -> "info", "failed" -> "warning", "error" -> "critical")(
            verdict.status)) ~
          ("observed" -> verdict.observed) ~ ("threshold" -> verdict.threshold) ~
          ("records" ->
            ("evaluated" -> (span.records - span.malformed)) ~ ("malformed" -> span.malformed)) ~
          ("message" -> s"${one.kind} ${verdict.status}")
        producer.send(new ProducerRecord(topic, s"$pipeline/$lane", compact(result)))
      }

    /** Waits until everything sent is stored, and only then lets Spark note the offsets. */
    def flush(): Unit = producer.flush()
  }
}
