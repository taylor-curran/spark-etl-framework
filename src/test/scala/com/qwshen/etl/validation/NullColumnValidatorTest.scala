package com.qwshen.etl.validation

import com.qwshen.etl.common.{JobContext, PipelineContext}
import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterAll, FunSuite, Matchers}

class NullColumnValidatorTest extends FunSuite with Matchers with BeforeAndAfterAll {
  private var session: SparkSession = _

  override def beforeAll(): Unit = {
    session = SparkSession.builder()
      .appName("NullColumnValidatorTest")
      .master("local[*]")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()
    session.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    if (session != null) {
      session.stop()
    }
  }

  private def createTestDataFrame(): DataFrame = {
    val spark = session
    import spark.implicits._
    Seq(
      (Some(1L), Some("alice@test.com"), Some("2023-01-01"), Some(10.0)),
      (Some(2L), None, Some("2023-01-02"), Some(20.0)),
      (Some(3L), Some("charlie@test.com"), None, None),
      (None, Some("dave@test.com"), Some("2023-01-04"), Some(Double.NaN)),
      (Some(5L), Some(""), Some("2023-01-05"), Some(50.0))
    ).toDF("user_id", "email", "created_at", "score")
  }

  private def createJobContext(viewName: String, df: DataFrame): JobContext = {
    implicit val s: SparkSession = session
    df.createOrReplaceTempView(viewName)
    JobContext(new PipelineContext(), Some(ConfigFactory.empty()))
  }

  private def initValidator(columns: String, thresholds: Option[String] = None, action: String = "warning", viewName: String = "test_view"): NullColumnValidator = {
    val validator = new NullColumnValidator()
    val properties = Seq(
      ("columns", columns),
      ("view", viewName),
      ("action", action)
    ) ++ thresholds.map(t => ("thresholds", t)).toSeq

    val config = ConfigFactory.empty()
    validator.init(properties, config)(session)
    validator
  }

  test("Basic null counting - correct null counts and percentages") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    val validator = initValidator("user_id,email,created_at,score")

    val result = validator.run(ctx)(session)
    result shouldBe defined

    val metrics = validator.collectMetrics(result)
    val metricsMap = metrics.toMap

    // user_id: 1 null out of 5
    metricsMap("null-count.user_id") shouldBe "1"
    metricsMap("null-percentage.user_id").toDouble shouldBe (0.2 +- 0.0001)

    // email: 1 null + 1 empty = 2 out of 5
    metricsMap("null-count.email") shouldBe "2"
    metricsMap("null-percentage.email").toDouble shouldBe (0.4 +- 0.0001)

    // created_at: 1 null out of 5
    metricsMap("null-count.created_at") shouldBe "1"
    metricsMap("null-percentage.created_at").toDouble shouldBe (0.2 +- 0.0001)

    // score: 1 null + 1 NaN = 2 out of 5
    metricsMap("null-count.score") shouldBe "2"
    metricsMap("null-percentage.score").toDouble shouldBe (0.4 +- 0.0001)
  }

  test("Threshold not exceeded - no exception and threshold-exceeded is false") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    val validator = initValidator("user_id,email", thresholds = Some("user_id:0.5,email:0.5"), action = "error")

    val result = validator.run(ctx)(session)
    result shouldBe defined

    val metrics = validator.collectMetrics(result)
    val metricsMap = metrics.toMap

    // thresholds not exceeded, so threshold-exceeded should be "false"
    metricsMap("null-threshold-exceeded.user_id") shouldBe "false"
    metricsMap("null-threshold-exceeded.email") shouldBe "false"
  }

  test("Threshold exceeded with error action - throws RuntimeException") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    // user_id has 0.2 null rate, threshold is 0.1 -> should exceed
    val validator = initValidator("user_id", thresholds = Some("user_id:0.1"), action = "error")

    val ex = intercept[RuntimeException] {
      validator.run(ctx)(session)
    }
    ex.getMessage should include("user_id")
    ex.getMessage should include("Null threshold violations")
  }

  test("Threshold exceeded with warning action - no exception thrown") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    // user_id has 0.2 null rate, threshold is 0.1 -> exceeds, but action is warning
    val validator = initValidator("user_id", thresholds = Some("user_id:0.1"), action = "warning")

    val result = validator.run(ctx)(session)
    result shouldBe defined

    val metrics = validator.collectMetrics(result)
    val metricsMap = metrics.toMap
    metricsMap("null-threshold-exceeded.user_id") shouldBe "true"
  }

  test("No thresholds configured - metrics emitted, no errors") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    val validator = initValidator("user_id,email")

    val result = validator.run(ctx)(session)
    result shouldBe defined

    val metrics = validator.collectMetrics(result)
    val metricsMap = metrics.toMap

    metricsMap should contain key "null-count.user_id"
    metricsMap should contain key "null-percentage.user_id"
    metricsMap should contain key "null-count.email"
    metricsMap should contain key "null-percentage.email"
    // no threshold-exceeded keys
    metricsMap.keys.filter(_.startsWith("null-threshold-exceeded")) shouldBe empty
  }

  test("Multiple columns with different null rates and thresholds") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    // user_id: 0.2, email: 0.4, created_at: 0.2
    // Thresholds: user_id:0.3 (passes), email:0.3 (fails), created_at:0.1 (fails)
    val validator = initValidator("user_id,email,created_at", thresholds = Some("user_id:0.3,email:0.3,created_at:0.1"), action = "error")

    val ex = intercept[RuntimeException] {
      validator.run(ctx)(session)
    }
    ex.getMessage should include("email")
    ex.getMessage should include("created_at")
    // user_id should not be in violations
    ex.getMessage should not include "Column 'user_id'"
  }

  test("Returns the original DataFrame unchanged") {
    val df = createTestDataFrame()
    val ctx = createJobContext("test_view", df)
    val validator = initValidator("user_id")

    val result = validator.run(ctx)(session)
    result shouldBe defined
    result.get.columns should contain theSameElementsAs df.columns
    result.get.count() shouldBe df.count()
  }
}
