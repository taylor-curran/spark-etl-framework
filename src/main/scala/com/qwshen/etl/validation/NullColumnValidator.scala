package com.qwshen.etl.validation

import com.qwshen.common.PropertyKey
import com.qwshen.etl.common.{Actor, JobContext}
import com.typesafe.config.Config
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.common.AttributeKey
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, isnan}
import org.apache.spark.sql.types.{DoubleType, FloatType}
import scala.collection.mutable.ArrayBuffer
import scala.util.{Failure, Success, Try}

/**
 * Validates columns for null/empty/NaN values, emitting per-column null count and percentage metrics.
 * Optionally enforces thresholds with configurable error/warning/ignore behavior.
 * Also reports metrics via OpenTelemetry.
 */
class NullColumnValidator extends Actor {
  @PropertyKey("columns", true)
  protected var _columns: Option[String] = None

  @PropertyKey("thresholds", false)
  protected var _thresholds: Option[String] = None

  @PropertyKey("action", false)
  protected var _action: Option[String] = Some("warning")

  @PropertyKey("view", true)
  protected var _view: Option[String] = None

  //parsed column names
  private var _columnNames: Seq[String] = Nil
  //parsed threshold map: column_name -> max_null_fraction
  private var _thresholdMap: Map[String, Double] = Map.empty[String, Double]
  //computed metrics stored for collectMetrics()
  private val _metricsBuffer: ArrayBuffer[(String, String)] = ArrayBuffer.empty[(String, String)]

  /**
   * Run the null column validation
   *
   * @param ctx - the execution context
   * @param session - the spark-session
   * @return
   */
  def run(ctx: JobContext)(implicit session: SparkSession): Option[DataFrame] = for {
    df <- this._view.flatMap(name => ctx.getView(name))
  } yield Try {
    val totalCount = df.count()
    val violations = ArrayBuffer.empty[String]

    //get the OTel meter for recording metrics
    val meter = GlobalOpenTelemetry.getMeter("com.qwshen.etl.validation.NullColumnValidator")
    val nullCountCounter = meter.counterBuilder("etl.validation.null_count").setDescription("Null count per column").build()
    val nullPercentageGauge = meter.gaugeBuilder("etl.validation.null_percentage").setDescription("Null percentage per column").build()
    val thresholdExceededCounter = meter.counterBuilder("etl.validation.null_threshold_exceeded").setDescription("Count of threshold exceeded events").build()

    for (columnName <- this._columnNames) {
      val trimmedCol = columnName.trim

      //build the null/empty filter, handling isnan only for numeric types
      val baseFilter = col(trimmedCol).isNull || col(trimmedCol) === ""
      val nullFilter = Try {
        val field = df.schema(trimmedCol)
        field.dataType match {
          case DoubleType | FloatType => baseFilter || isnan(col(trimmedCol))
          case _ => baseFilter
        }
      }.getOrElse(baseFilter)

      val nullCount = df.filter(nullFilter).count()
      val nullPercentage = if (totalCount > 0) nullCount / totalCount.toDouble else 0.0

      //store metrics for collectMetrics()
      this._metricsBuffer.append((s"null-count.$trimmedCol", nullCount.toString))
      this._metricsBuffer.append((s"null-percentage.$trimmedCol", f"$nullPercentage%.6f"))

      //emit OTel metrics
      val attributes = Attributes.of(AttributeKey.stringKey("column"), trimmedCol)
      nullCountCounter.add(nullCount, attributes)
      nullPercentageGauge.set(nullPercentage, attributes)

      //check threshold if configured for this column
      this._thresholdMap.get(trimmedCol) match {
        case Some(maxFraction) =>
          val exceeded = nullPercentage > maxFraction
          this._metricsBuffer.append((s"null-threshold-exceeded.$trimmedCol", exceeded.toString))
          if (exceeded) {
            violations.append(s"Column '$trimmedCol': null percentage ${"%.6f".format(nullPercentage)} exceeds threshold ${"%.6f".format(maxFraction)}")
            thresholdExceededCounter.add(1, attributes)
          }
        case None =>
      }
    }

    //enforce action on violations
    if (violations.nonEmpty) {
      this._action.getOrElse("warning") match {
        case "error" => throw new RuntimeException(s"Null threshold violations: ${violations.mkString("; ")}")
        case "warning" => violations.foreach(v => logger.warn(v))
        case "ignore" =>
      }
    }

    df
  } match {
    case Success(result) => result
    case Failure(ex: RuntimeException) => throw ex
    case Failure(ex) => throw new RuntimeException("Failed during null column validation", ex)
  }

  /**
   * Initialize the NullColumnValidator
   */
  override def init(properties: Seq[(String, String)], config: Config)(implicit session: SparkSession): Unit = {
    super.init(properties, config)

    //parse column names
    this._columnNames = this._columns.map(_.split(",").map(_.trim).filter(_.nonEmpty).toSeq).getOrElse(Nil)
    if (this._columnNames.isEmpty) {
      throw new RuntimeException("The columns property must not be empty in NullColumnValidator.")
    }

    //parse thresholds
    this._thresholdMap = this._thresholds.map(_.split(",").map(_.trim).filter(_.nonEmpty).map { entry =>
      val parts = entry.split(":")
      if (parts.length != 2) {
        throw new RuntimeException(s"Invalid threshold format: '$entry'. Expected 'column_name:max_null_fraction'.")
      }
      (parts(0).trim, parts(1).trim.toDouble)
    }.toMap).getOrElse(Map.empty[String, Double])

    //validate action
    this.validate(this._action, "The action in NullColumnValidator must be either error, warning or ignore.", Seq("error", "warning", "ignore"))
  }

  /**
   * Collect metrics of current actor
   * @param df
   * @return
   */
  override def collectMetrics(df: Option[DataFrame]): Seq[(String, String)] = this._metricsBuffer.toSeq

  /**
   * The comma-separated list of column names to check
   * @param value
   * @return
   */
  def columns(value: String): NullColumnValidator = { this._columns = Some(value); this }

  /**
   * The comma-separated list of column_name:max_null_fraction thresholds
   * @param value
   * @return
   */
  def thresholds(value: String): NullColumnValidator = { this._thresholds = Some(value); this }

  /**
   * The action when threshold is exceeded - error, warning or ignore
   * @param value
   * @return
   */
  def action(value: String): NullColumnValidator = { this._action = Some(value); this }

  /**
   * The view to be validated.
   * @param view
   * @return
   */
  def forView(view: String): NullColumnValidator = { this._view = Some(view); this }
}
