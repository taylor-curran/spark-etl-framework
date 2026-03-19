package com.qwshen.etl.observability

import com.qwshen.common.logging.Loggable
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.metrics.{Meter, ObservableLongGauge}
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk

import scala.util.{Failure, Success, Try}

/**
 * Utility object for emitting pipeline metrics via OpenTelemetry Protocol (OTLP).
 *
 * Reads standard OTel environment variables (OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_SERVICE_NAME, etc.)
 * to configure the SDK automatically.
 */
object OtelMetricsEmitter extends Loggable {

  private lazy val otelSdk = Try {
    AutoConfiguredOpenTelemetrySdk.initialize()
  }

  private lazy val meter: Option[Meter] = otelSdk match {
    case Success(sdk) => Some(sdk.getOpenTelemetrySdk.getMeter("spark-etl-framework"))
    case Failure(t) =>
      logger.warn(s"Failed to initialize OpenTelemetry SDK: ${t.getMessage}")
      None
  }

  /**
   * Check if OTel environment variables are present, indicating OTel should be enabled by default.
   */
  def isOtelEnvironmentPresent: Boolean = {
    sys.env.contains("OTEL_EXPORTER_OTLP_ENDPOINT") || sys.env.contains("OTEL_SERVICE_NAME")
  }

  /**
   * Emit metrics entries via OpenTelemetry.
   *
   * @param pipelineName the name of the pipeline
   * @param entries      the metric entries to emit (each contains jobName, actionName, key, value)
   */
  def emitMetrics(pipelineName: String, entries: Seq[MetricEntryData]): Unit = meter.foreach { m =>
    entries.foreach { entry =>
      val attrs = Attributes.of(
        AttributeKey.stringKey("pipeline.name"), pipelineName,
        AttributeKey.stringKey("job.name"), entry.jobName,
        AttributeKey.stringKey("action.name"), entry.actionName
      )

      entry.key match {
        case "status" =>
          val counter = m.counterBuilder(s"pipeline.action.${entry.value}")
            .setDescription(s"Count of action executions with status ${entry.value}")
            .build()
          counter.add(1, attrs)

        case k if isNumericMetric(k) =>
          parseNumericValue(entry.value).foreach { numVal =>
            m.gaugeBuilder(s"pipeline.action.$k")
              .setDescription(s"Gauge for $k")
              .ofLongs()
              .buildWithCallback(measurement => measurement.record(numVal, attrs))
          }

        case _ =>
          //non-numeric metrics (ddl-schema, sql-stmt, etc.) are skipped for OTel emission
      }
    }
  }

  /**
   * Shutdown the OTel SDK gracefully, flushing any pending metrics.
   */
  def shutdown(): Unit = otelSdk.foreach { sdk =>
    Try(sdk.getOpenTelemetrySdk.shutdown()) match {
      case Failure(t) => logger.warn(s"Error shutting down OpenTelemetry SDK: ${t.getMessage}")
      case _ =>
    }
  }

  private def isNumericMetric(key: String): Boolean = {
    key == "row-count" || key == "estimate-size" || key.startsWith("null-count-")
  }

  private def parseNumericValue(value: String): Option[Long] = {
    //handle "estimate-size" values like "1234 bytes" by stripping non-numeric suffixes
    val cleaned = value.replaceAll("[^0-9\\-]", "")
    Try(cleaned.toLong).toOption
  }
}

/**
 * Data class for passing metric entries to OtelMetricsEmitter.
 * This mirrors PipelineRunner's private MetricEntry but is accessible outside that class.
 */
case class MetricEntryData(jobName: String, actionName: String, key: String, value: String)
