package com.sparkutils.qualityTests

import com.sparkutils.quality._
import com.sparkutils.quality.functions.{flatten_rule_results, unpack_id_triple}
import com.sparkutils.quality.impl.{OverallResult, RuleSuiteHelpers, Runners}
import com.sparkutils.qualityTests.RuleEngineTest.{rulesRaw, testData}
import com.sparkutils.qualityTests.util.SharedPureConnectTests
import com.sparkutils.testing.TestUtils.debug
import org.apache.spark.sql.{DataFrame, SaveMode, ShimUtils, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import org.scalatest.Matchers

import java.util

case class TestOn(product: String, account: String, subcode: Int)

case class NewPosting(transfer_type: String, account: String, product: String, subcode: Int)
case class Posting(transfer_type: String, account: String)

object RuleEngineTest {

  val testData=Seq(
    TestOn("edt", "4201", 40),
    TestOn("otc", "5201", 40),
    TestOn("fi", "4251", 50),
    TestOn("fx", "4206", 90),
    TestOn("fxotc", "4201", 40),
    TestOn("eqotc", "4201", 60)
  )

  val DDL = "ARRAY<STRUCT<`transfer_type`: STRING, `account`: STRING, `product`: STRING, `subcode`: INTEGER >>"

  def rulesRaw(expressionRules: Seq[(ExpressionRule, RunOnPassProcessor)]) = {
    registerLambdaFunctions(Seq(
      LambdaFunction("account_row", "(transfer_type, account) -> named_struct('transfer_type', transfer_type, 'account', account, 'product', product, 'subcode', subcode)", Id(123, 23)),
      LambdaFunction("account_row", "transfer_type -> account_row(transfer_type, account)", Id(123, 24)),
      LambdaFunction("subcode", "(transfer_type, sub) -> updateField(account_row(transfer_type, account), 'subcode', sub)", Id(123, 25))
    ))

    val rules =
      for { ((exp, processor), idOffset) <- expressionRules.zipWithIndex }
        yield Rule(Id(100 * idOffset, 1), exp, processor)

    val rsId = Id(1, 1)
    val ruleSuite = RuleSuite(rsId, Seq(
      RuleSet(Id(50, 1), rules
      )))

    ruleSuite
  }

}

trait RuleEngineTestBase extends SharedPureConnectTests with Matchers {

  def debugRules(expressionRules: (ExpressionRule, RunOnPassProcessor) *) =
    irules(expressionRules, true)

  def rules(expressionRules: (ExpressionRule, RunOnPassProcessor) *) =
    irules(expressionRules)

  def irules(expressionRules: Seq[(ExpressionRule, RunOnPassProcessor)], debugMode: Boolean = false, compileEvals: Boolean = true, transformRuleSuite: RuleSuite => RuleSuite = identity) = {
    val ruleSuite = rulesRaw(expressionRules)
    if (ShimUtils.isClassic(SparkSession.active))
      (dataFrame: DataFrame) =>
        Runners.ruleEngineRunner(transformRuleSuite(ruleSuite), debugMode = debugMode,
          resolveWith = if (doResolve.get()) Some(dataFrame) else None, compileEvals = compileEvals).get
    else
      (_: DataFrame) =>
        ShimUtils.callFunction("rule_engine_runner", lit(RuleSuiteHelpers.serialize(transformRuleSuite(ruleSuite))),
          lit(""), lit(debugMode)
        )
  }

  def doTestProbabilityRules(overallResult: OverallResult): Unit = evalCodeGens {
    val rer = irules(
      Seq((ExpressionRule("0.6"), RunOnPassProcessor(1000, Id(1040,1),
        OutputExpression("array(account_row('from'), account_row('to', 'other_account1'))"))))
      , transformRuleSuite = _.withProbablePass(overallResult.probablePass))

    val testDataDF = {
      val s = sparkSession
      import s.implicits._
      testData.toDF()
    }

    import com.sparkutils.quality.implicits._

    val outdf = testDataDF.withColumn("together", rer(testDataDF))

    val res = outdf.select("together.*").as[RuleEngineResult[Seq[Posting]]].collect()
    assert(res(0).result.isEmpty)
    assert(res(0).salientRule.isEmpty)
    assert(res(0).ruleSuiteResults.overallResult == overallResult.currentResult)
  }

  def doSimpleProductionRules(): Unit = {
    val rer = irules(
      Seq((ExpressionRule("product = 'edt' and subcode = 40"), RunOnPassProcessor(1000, Id(1040, 1),
        OutputExpression("array(account_row('from'), account_row('to', 'other_account1'))"))),
        (ExpressionRule("product like '%fx%'"), RunOnPassProcessor(1001, Id(1042, 1),
          OutputExpression("array(named_struct('transfer_type', 'from', 'account', 'another_account', 'product', product, 'subcode', subcode), named_struct('transfer_type', 'to', 'account', account, 'product', product, 'subcode', subcode))"))),
        (ExpressionRule("product = 'eqotc'"), RunOnPassProcessor(1002, Id(1043, 1),
          OutputExpression("array(subcode('fromWithField', 6000), account_row('to', 'other_account1'))")))
      ), compileEvals = false
    )

    val testDataDF = {
      val s = sparkSession
      import s.implicits._
      testData.toDF()
    }

    import com.sparkutils.quality.implicits._
    defaultAndForceConnect {
      val outdf = testDataDF.withColumn("together", rer(testDataDF))
      //outdf.show
      debug(outdf.select("together.*").show())
      val res = outdf.select("together.*").as[RuleEngineResult[Seq[NewPosting]]].collect()
      // #112 - overall should make sense
      val (passed, failed) = res.zipWithIndex.partition {
        _._1.ruleSuiteResults.overallResult == Passed
      }
      passed.map(_._2) shouldBe Seq(0, 3, 4, 5)
      failed.map(_._2) shouldBe Seq(1, 2)

      // this row will fail as the 0.6 doesn't class as a pass for the output expression - regardless of overall status
      assert(res(0).result.contains(Seq(NewPosting("from", "4201", "edt", 40), NewPosting("to", "other_account1", "edt", 40))))
      assert(res(0).salientRule.contains(SalientRule(Id(1, 1), Id(50, 1), Id(0, 1))))
      // #128 - the other rule should be Unevaluated
      val rr0 = res(0).ruleSuiteResults.ruleSetResults(Id(50,1)).ruleResults
      val rr0r = Seq(rr0(Id(100,1)), rr0(Id(200,1)))
      v3_5_and_above { // spark 3/3.1 don't actually respect the compilation flag
        // NOTE - test will/may fail on dbr 18 shared setup as it's actually inCodeGen always and the client setup doesn't matter
        if (inCodegen) {
          rr0r shouldBe Seq(UnevaluatedRule, UnevaluatedRule)
        } else {
          rr0r shouldBe Seq(Failed, Failed)
        }
      }

      // TestOn("fx", "4206", 90),
      //    TestOn("fxotc", "4201", 40),
      assert(res(3).result.contains(Seq(NewPosting("from", "another_account", "fx", 90), NewPosting("to", "4206", "fx", 90))))
      assert(res(4).result.contains(Seq(NewPosting("from", "another_account", "fxotc", 40), NewPosting("to", "4201", "fxotc", 40))))
      assert(res(3).salientRule.contains(SalientRule(Id(1, 1), Id(50, 1), Id(100, 1))))
      assert(res(4).salientRule.contains(SalientRule(Id(1, 1), Id(50, 1), Id(100, 1))))
      // #128 - the other rule should be Unevaluated
      def rr34(i: Int) = {
        val rr1 = res(i).ruleSuiteResults.ruleSetResults(Id(50, 1)).ruleResults
        val rr1r = Seq(rr1(Id(0, 1)), rr1(Id(200, 1)))
        if (inCodegen) {
          rr1r shouldBe Seq(Failed, UnevaluatedRule)
        } else {
          rr1r shouldBe Seq(Failed, Failed)
        }
      }
      v3_5_and_above { // spark 3/3.1 don't actually respect the compilation flag
        rr34(3)
        rr34(4)
      }

      // did the field replace work
      assert(res(5).result.contains(Seq(NewPosting("fromWithField", "4201", "eqotc", 6000), NewPosting("to", "other_account1", "eqotc", 60))))
      // #128 - the other rule should be Unevaluated
      val rr2 = res(5).ruleSuiteResults.ruleSetResults(Id(50,1)).ruleResults
      val rr2r = Seq(rr2(Id(0,1)), rr2(Id(100,1)))
      v3_5_and_above { // spark 3/3.1 don't actually respect the compilation flag
        if (inCodegen) {
          rr2r shouldBe Seq(Failed, Failed)
        } else {
          rr2r shouldBe Seq(Failed, Failed)
        }
      }
    }
  }

  def doTestFlattenResults(): Unit =  {
    val rer = rules(
      (ExpressionRule("product = 'edt' and subcode = 40"), RunOnPassProcessor(1000, Id(1040,1),
        OutputExpression("array(account_row('from', account), account_row('to', 'other_account1'))"))),
      (ExpressionRule("product like '%fx%'"), RunOnPassProcessor(1001, Id(1041,1),
        OutputExpression("array(named_struct('transfer_type', 'from', 'account', 'another_account', 'product', product, 'subcode', subcode), named_struct('transfer_type', 'to', 'account', account, 'product', product, 'subcode', subcode))")))
    )

    val s = sparkSession
    import s.implicits._

    val testDataDF = testData.toDF()

    val interimT = testDataDF.withColumn("together", rer(testDataDF)).cache()
    val outdfi = interimT.selectExpr("explode(flattenRuleResults(together)) as expl")
    val outdfi2 = interimT.select(explode(flatten_rule_results(col("together"))) as "expl")
    assert(outdfi.union(outdfi2).distinct().count() == outdfi.distinct().count())

    debug {
      println("outdfi show")

      outdfi.show()
      outdfi.printSchema()
    }

    val interim = outdfi.selectExpr("expl.result")
    debug {
      interim.printSchema()
      interim.show()
    }

    val res = interim.as[Seq[Posting]].collect()
    assert(res(0) == Seq(Posting("from", "4201"), Posting("to","other_account1")))
    assert(res(6) == Seq(Posting("from", "another_account"), Posting("to","4206")))
    assert(res(8) == Seq(Posting("from", "another_account"), Posting("to","4201")))
  }

  def doTestSalience(): Unit = {
    val rer = rules(
      (ExpressionRule("product = 'eqotc' and account = '4201'"), RunOnPassProcessor(100, Id(1040,1),
        OutputExpression("array(updateField(account_row('fr', account), 'transfer_type', 'from'), account_row('to', 'other_account1'))"))),
      (ExpressionRule("account = '4201'"), RunOnPassProcessor(1000, Id(1041,1),
        OutputExpression("array(named_struct('transfer_type', 'from', 'account', 'another_account', 'product', product, 'subcode', subcode), named_struct('transfer_type', 'to', 'account', account, 'product', product, 'subcode', subcode))")))
    )

    val testDataDF = {
      val s = sparkSession
      import s.implicits._
      testData.toDF()
    }

    // # 75 has issues with encoding on interpreted with dbr 15.4
    import frameless._

    val outdf = testDataDF.withColumn("together", rer(testDataDF)).selectExpr("*", "together.result")
    debug( outdf.show() )

    val res = outdf.select("result").as[Option[Seq[Posting]]](TypedExpressionEncoder[Option[Seq[Posting]]]).collect()
    val just4201 = Seq(Posting("from", "another_account"), Posting("to","4201"))
    assert(res(0).contains(just4201))
    assert(res(4).contains(just4201))
    assert(res(5).contains(Seq(Posting("from", "4201"), Posting("to", "other_account1"))))

    // prove unpackIdTriple works
    val srulec = outdf.select(unpack_id_triple(col("together.salientRule")) as "salientRule").selectExpr("salientRule.*")
    val srule = outdf.selectExpr("unpackIdTriple(together.salientRule) as salientRule").selectExpr("salientRule.*")
    assert(srule.union(srulec).distinct().count() == srule.distinct().count())

    // need Option for the int's because they may be null.
    val sruleres = srule.select("ruleSuiteId","ruleSuiteVersion","ruleSetId","ruleSetVersion","ruleId","ruleVersion").
      as[(Option[Int],Option[Int],Option[Int],Option[Int],Option[Int],Option[Int])](
        TypedExpressionEncoder[(Option[Int],Option[Int],Option[Int],Option[Int],Option[Int],Option[Int])]).collect()
    assert(sruleres(0) == (Some(1),Some(1),Some(50),Some(1),Some(100),Some(1)))
    // prove it's all nulls here i.e. salientRule is null if no rule matched
    val nulls = (None,None,None,None,None,None)
    assert(sruleres(1) == nulls)
    assert(sruleres(2) == nulls)
    assert(sruleres(3) == nulls)
  }

  def doTestDebug(): Unit = {
    val rer = debugRules(
      (ExpressionRule("product = 'eqotc' and account = '4201'"), RunOnPassProcessor(100, Id(1040,1),
        OutputExpression("array(account_row('from', account), account_row('to', 'other_account1'))"))),
      (ExpressionRule("account = '4201'"), RunOnPassProcessor(1000, Id(1041,1),
        OutputExpression("array(named_struct('transfer_type', 'from', 'account', 'another_account', 'product', product, 'subcode', subcode), named_struct('transfer_type', 'to', 'account', account, 'product', product, 'subcode', subcode))")))
    )

    val testDataDF = {
      val s = sparkSession
      import s.implicits._
      testData.toDF()
    }
    import frameless._

    val outdf = testDataDF.withColumn("together", rer(testDataDF)).selectExpr("*", "together.result")
    debug {
      outdf.show()
      outdf.printSchema()
    }

    val res = outdf.select("result").as[Option[Seq[(Int, Seq[Posting])]]](TypedExpressionEncoder[Option[Seq[(Int, Seq[Posting])]]]).collect()
    val just4201 = Seq(Posting("from", "another_account"), Posting("to","4201"))
    val justSeq = (1000, just4201)
    assert(res(0).contains(Seq(justSeq)))
    assert(res(4).contains(Seq(justSeq)))
    assert(res(5).contains(Seq((100, Seq(Posting("from", "4201"), Posting("to", "other_account1"))), justSeq)))
  }

  import com.sparkutils.quality._
  import org.apache.spark.sql.{Row, SparkSession}
  import org.apache.spark.sql.functions._
  import org.apache.spark.sql.types._

  /* Constructs rules directly, with unique IDs and ascending first-match priority. */
  private def suite(predicatesAndOutputs: Seq[(String, String)]): RuleSuite =
    RuleSuite(Id(1, 1), Seq(RuleSet(Id(1, 1), predicatesAndOutputs.zipWithIndex.map {
      case ((predicate, output), offset) =>
        val index = offset + 1
        Rule(Id(index, 1), ExpressionRule(predicate),
          RunOnPassProcessor(index, Id(index, 1), OutputExpression(output)))
    })))

  /* Reproduces input 21 incorrectly selecting the final rule under generated execution.
  *  Courtesy of Karthik Parameswaran */
  def do159wrongMatchedRule(vpf: Int): Unit = {
    val spark = sparkSession

    val schema = new StructType().add("INPUT_ID", IntegerType).add("RAW_SELECTOR", IntegerType)
    import scala.collection.JavaConverters._
    val inputs = ( (1 to 56).map(index => Row(index, index)) :+ Row(57, null) ).asJava

    val source = {
      val t = spark.createDataFrame(inputs, schema)
        .withColumn("SELECTOR", when(col("RAW_SELECTOR").isNotNull, col("RAW_SELECTOR") + lit(0)))
        .withColumn("MATCHED_VALUE", lit(null).cast(StringType))
        .withColumn("MATCHED_NUMBER", lit(null).cast(IntegerType))

      if (inCodegen) {
        t.repartition(4)
      } else
        t
    }
    val rules = suite((1 to 55).map { index =>
      (if (index == 55) "TRUE" else s"SELECTOR = $index") ->
        s"named_struct('MATCHED_VALUE', 'RULE_$index', 'MATCHED_NUMBER', $index)"
    })
    val output = new StructType().add("MATCHED_VALUE", StringType).add("MATCHED_NUMBER", IntegerType)

    val df = source.select(col("INPUT_ID"),
      ruleEngineRunner(rules,Some(output), variablesPerFunc = vpf).as("together")
    ).select("INPUT_ID", "together.result.*")
    //df.orderBy("input_id").show(56)

    val rows = df.collect()

    rows.foreach { row =>
      val inputId = row.getAs[Int]("INPUT_ID")
      val expected = math.min(inputId, 55)
      row.getAs[String]("MATCHED_VALUE") shouldBe s"RULE_$expected"
      row.getAs[Int]("MATCHED_NUMBER") shouldBe expected
    }

  }

  /* Reproduces outer coalesce null flags leaking into separately compiled runner code.
   * Courtesy of Karthik Parameswaran */
  def do159Null(): Unit = {
    val spark = sparkSession

    val fillerNames = (1 to 40).map(index => s"EXTRA_$index")
    val schema = StructType(Seq(StructField("RAW_LOG", StringType),
      StructField("RAW_VALID", BooleanType), StructField("RAW_AMOUNT", DecimalType(20, 6))) ++
      fillerNames.map(name => StructField(name, StringType)))

    val data = Seq("", true, new java.math.BigDecimal("2.5")) ++ Seq.fill(40)(null)
    val rawrows = new java.util.ArrayList[Row]()
    rawrows.add(Row.fromSeq(data))

    val source = spark.createDataFrame(rawrows, schema)

    val coalesced = source.withColumn("PositionErrorLog", coalesce(col("RAW_LOG"), lit("")))
      .withColumn("ValidPosition", coalesce(col("RAW_VALID"), lit(true)))
    val derived = fillerNames.foldLeft(coalesced) { (frame, name) =>
      frame.withColumn(name, coalesce(col(name), lit("")))
    }
    val output = new StructType().add("EclEffectiveInterestRate", DecimalType(20, 6))
      .add("PositionErrorLog", StringType).add("ValidPosition", BooleanType)
    val second = suite(Seq(
      "ValidPosition = false" ->
        "named_struct('EclEffectiveInterestRate', cast(0 as decimal(20,6)), 'PositionErrorLog', PositionErrorLog, 'ValidPosition', ValidPosition)",
      "RAW_AMOUNT IS NOT NULL" ->
        "named_struct('EclEffectiveInterestRate', RAW_AMOUNT / 100, 'PositionErrorLog', PositionErrorLog, 'ValidPosition', ValidPosition)",
      "TRUE" ->
        "named_struct('EclEffectiveInterestRate', cast(0 as decimal(20,6)), 'PositionErrorLog', PositionErrorLog, 'ValidPosition', ValidPosition)"))

    val rows = derived.select(col("*"), ruleEngineRunner(second, Some(output)).as("second")).collect()
    rows.length shouldBe 1
  }

  def do161VolatileDatabricksRewrite(): Unit = {
    val rerNested = irules(
      Seq((ExpressionRule("sub1 = 40"), RunOnPassProcessor(1000, Id(1040, 1),
        OutputExpression("named_struct('a', 'on', 'sub1', sub1)"))),
        (ExpressionRule("true"), RunOnPassProcessor(1002, Id(1043, 1),
          OutputExpression("named_struct('a', '122', 'sub1', sub1)")))
      ), compileEvals = false, transformRuleSuite = _.copy(id = Id(100000,10000))
    )
    val rerTop = irules(
      Seq((ExpressionRule("product = 'edt'"), RunOnPassProcessor(1000, Id(1040, 1),
        OutputExpression("named_struct('c', 'oh', 'sub1', sub1)"))),
        (ExpressionRule("true"), RunOnPassProcessor(1002, Id(1043, 1),
          OutputExpression("null")))
      ), compileEvals = false
    )

    val rawTestDataDF = {
      val s = sparkSession
      import s.implicits._
      testData.toDF()
    }
    rawTestDataDF.write.mode(SaveMode.Overwrite).parquet(outputDir + "/tmp")
    val testDataDF = sparkSession.read.parquet(outputDir + "/tmp")

    val outdf = testDataDF.selectExpr("product", "account", "subcode", " try_cast(subcode as bigint) sub1").//.repartition(2)
      withColumn("result", rerNested(testDataDF).getField("result")).
      drop("sub1").
      select("result.*","*").//, "nested.result.a as a").
      withColumn("result", rerTop(testDataDF).getField("result")).
      drop("sub1").
      select("result.*", "*")
    // this filter is essential to triggering the failure
      .filter("sub1 = 40")

    //outdf.explain(true)

    // the test is whether there is a compilation issue or not
    outdf.collect()

    /* the databricks plan shows heavy nesting on the failing case, which re-nests the rulerunners (the filter has top 1,1 nesting nested 100000,10000)

== Optimized Logical Plan ==
Project [result#1545.c AS c#1546, result#1545.sub1 AS sub1#1547L, a#1543, product#1536, account#1537, subcode#1538, result#1545]
+- Project [result#1542.a AS a#1543, product#1536, account#1537, subcode#1538, zerocodegen(RuleEngineRunner(Id(1,1))((product#1536 = edt), true, named_struct(c, oh, sub1, result#1542.sub1), null), RuleEngineRunner(Id(1,1))((product#1536 = edt), true, named_struct(c, oh, sub1, result#1542.sub1), null), false, false).result AS result#1545]
   +- Project [product#1536, account#1537, subcode#1538, zerocodegen(RuleEngineRunner(Id(100000,10000))((sub1#1539L = 40), true, named_struct(a, on, sub1, sub1#1539L), named_struct(a, 122, sub1, sub1#1539L)), RuleEngineRunner(Id(100000,10000))((sub1#1539L = 40), true, named_struct(a, on, sub1, sub1#1539L), named_struct(a, 122, sub1, sub1#1539L)), false, false).result AS result#1542]
      +- Project [product#1536, account#1537, subcode#1538, try_cast(subcode#1538 as bigint) AS sub1#1539L]
         +- Filter (zerocodegen(RuleEngineRunner(Id(1,1))((product#1536 = edt), true, named_struct(c, oh, sub1, zerocodegen(RuleEngineRunner(Id(100000,10000))((subcode#1538 = 40), true, named_struct(a, on, sub1, try_cast(subcode#1538 as bigint)), named_struct(a, 122, sub1, try_cast(subcode#1538 as bigint))), RuleEngineRunner(Id(100000,10000))((subcode#1538 = 40), true, named_struct(a, on, sub1, try_cast(subcode#1538 as bigint)), named_struct(a, 122, sub1, try_cast(subcode#1538 as bigint))), false, false).result.sub1), null), RuleEngineRunner(Id(1,1))((product#1536 = edt), true, named_struct(c, oh, sub1, zerocodegen(RuleEngineRunner(Id(100000,10000))((subcode#1538 = 40), true, named_struct(a, on, sub1, try_cast(subcode#1538 as bigint)), named_struct(a, 122, sub1, try_cast(subcode#1538 as bigint))), RuleEngineRunner(Id(100000,10000))((subcode#1538 = 40), true, named_struct(a, on, sub1, try_cast(subcode#1538 as bigint)), named_struct(a, 122, sub1, try_cast(subcode#1538 as bigint))), false, false).result.sub1), null), false, false).result.sub1 = 40)
            +- Relation [product#1536,account#1537,subcode#1538] parquet

vs "with Volatile"

== Optimized Logical Plan ==
Project [result#1867.c AS c#1868, result#1867.sub1 AS sub1#1869L, a#1865, product#1858, account#1859, subcode#1860, result#1867]
+- Filter (isnotnull(result#1867.sub1) AND (result#1867.sub1 = 40))
   +- Project [result#1864.a AS a#1865, product#1858, account#1859, subcode#1860, zerocodegen(RuleEngineRunner(Id(1,1))((product#1858 = edt), true, named_struct(c, oh, sub1, result#1864.sub1), null), RuleEngineRunner(Id(1,1))((product#1858 = edt), true, named_struct(c, oh, sub1, result#1864.sub1), null), false, false).result AS result#1867]
      +- Project [product#1858, account#1859, subcode#1860, zerocodegen(RuleEngineRunner(Id(100000,10000))((sub1#1861L = 40), true, named_struct(a, on, sub1, sub1#1861L), named_struct(a, 122, sub1, sub1#1861L)), RuleEngineRunner(Id(100000,10000))((sub1#1861L = 40), true, named_struct(a, on, sub1, sub1#1861L), named_struct(a, 122, sub1, sub1#1861L)), false, false).result AS result#1864]
         +- Project [product#1858, account#1859, subcode#1860, try_cast(subcode#1860 as bigint) AS sub1#1861L]
            +- Relation [product#1858,account#1859,subcode#1860] parquet


     */
  }


}

class RuleEngineTest extends RuleEngineTestBase {

  test("161 Databricks with filter ExprCode re-use rewrite") { evalCodeGensNoResolve {
    do161VolatileDatabricksRewrite()
  }}

  test("159 global null pair") { evalCodeGensNoResolve {
    do159Null()
  } }

  test("159 wrongMatchedRule") { evalCodeGensNoResolve {
    do159wrongMatchedRule(40) // default
    do159wrongMatchedRule(20) // grouping size would be 1, so early exit would not trigger per 159
  } }

  test("testSimpleProductionRules Connect") { connectOnly{
    doSimpleProductionRules()
  } }

  test("testProbabilityRuleFail") { doTestProbabilityRules(OverallResult(currentResult = Failed)) }

  test("testProbabilityRulePass") { doTestProbabilityRules(OverallResult(probablePass = 0.6, currentResult = Passed)) }

  test("scalarSubqueryAsOutputExpressionInStruct") { evalCodeGensNoResolve {
    v3_4_and_above {
      // assert that using a join to test with is fine even when nested
      val s = sparkSession
      import s.implicits._

      val seq = Seq(0, 1, 2, 3, 4)
      val df = seq.toDF("i") // Force GenericArrayData instead of UnsafeArrayData
      df.write.mode("overwrite").parquet(outputDir + "/i_s_hav_it") // force relation as LocalRelation is driver only so no serialisation attempted
      val tableName = "the_I_s_Have_It"
      sparkSession.read.parquet(outputDir + "/i_s_hav_it").
        createOrReplaceTempView(tableName)

      // this won't work directly as it's not serializable, it must be a 'top-level' field.
      def sub(comp: String = "> 2", tableSuffix: String = "") = s"struct((select max(i_s$tableSuffix.i) from $tableName i_s$tableSuffix where i_s$tableSuffix.i $comp))"

      val rs = RuleSuite(Id(1, 1), Seq(
        RuleSet(Id(50, 1), Seq(
          Rule(Id(101, 1), ExpressionRule(s"(select max(i) > 1 from $tableName)"), RunOnPassProcessor(1000, Id(3010, 1),
            OutputExpression(sub("> main.i"))))
        ))
      ))
      val testDF = seq.toDF("i").as("main")
      testDF.collect()
      val resdf = testDF.transform(ruleEngineWithStructFOT(rs))
      try {
        val res = resdf.selectExpr("ruleEngine.result.col1").as[Option[Int]].collect()
        assert(res.count(_.isEmpty) == 1)
        assert(res.flatten.forall(_ == 4))
      } catch {
        case t: Throwable =>
          throw t
      }
    }
  } }

  test("scalarSubqueryAsOutputExpression") { evalCodeGensNoResolve {
    v3_4_and_above {
      // assert that using a join to test with is fine even when nested
      val s = sparkSession
      import s.implicits._

      val seq = Seq(0, 1, 2, 3, 4)
      val df = seq.toDF("i") // Force GenericArrayData instead of UnsafeArrayData
      val tableName = "the_I_s_Have_It"
      df.createOrReplaceTempView(tableName)

      // this won't work directly as it's not serializable, it must be a 'top-level' field.
      def sub(comp: String = "> 2", tableSuffix: String = "") = s"select max(i_s$tableSuffix.i) from $tableName i_s$tableSuffix where i_s$tableSuffix.i $comp"

      val rs = RuleSuite(Id(1, 1), Seq(
        RuleSet(Id(50, 1), Seq(
          Rule(Id(101, 1), ExpressionRule("true"), RunOnPassProcessor(1000, Id(3010, 1),
            OutputExpression(sub("> main.i"))))
        ))
      ))
      val testDF = seq.toDF("i")
      testDF.collect()
      val resdf = testDF.transform(ruleEngineWithStructFOT(rs))
      try {
        val res = resdf.selectExpr("ruleEngine.result").as[Option[Int]].collect()
        assert(res.count(_.isEmpty) == 1)
        assert(res.flatten.forall(_ == 4))
      } catch {
        case t: Throwable =>
          throw t
      }
    }
  } }

  test("scalarSubqueryAsOutputExpressionViaLambdaParam") { evalCodeGensNoResolve {
    v3_4_and_above {
      // using subqueries in lambdas does not work, it can't see the outer scope when it's a lambda variable, assume it's something like bind being called after subquery

      // assert that using a join to test with is fine even when nested
      val s = sparkSession
      import s.implicits._

      val seq = Seq(0, 1, 2, 3, 4)
      val df = seq.toDF("i") // Force GenericArrayData instead of UnsafeArrayData
      val tableName = "the_I_s_Have_It"
      df.createOrReplaceTempView(tableName)

      // the struct(( sub )).col1 'trick' allows parsing
      def sub(tableSuffix: String = "") = s"ii -> select named_struct('themax', max(i_s$tableSuffix.i), 'thedouble', max(i_s$tableSuffix.i) * 2) from $tableName i_s$tableSuffix where i_s$tableSuffix.i > ii"

      val rs = RuleSuite(Id(1, 1), Seq(
        RuleSet(Id(50, 1), Seq(
          Rule(Id(101, 1), ExpressionRule("true"), RunOnPassProcessor(1000, Id(3010, 1),
            OutputExpression("genMax(i).thedouble")))
        ))
      ), Seq(LambdaFunction("genMax", sub(), Id(2404,1))))
      val testDF = seq.toDF("i")
      testDF.collect()
      def testRes(resdf: DataFrame): Unit = {
        try {
          val res = resdf.selectExpr("ruleEngine.result").as[Option[Int]].collect()
          assert(res.count(_.isEmpty) == 1)
          assert(res.flatten.forall(_ == 8))
        } catch {
          case t: Throwable =>
            throw t
        }
      }

      // test no alias paths as well
      testRes(testDF.transform(ruleEngineWithStructFOT(rs, alias = null)).asInstanceOf[DataFrame])
      testRes(testDF.transform(ruleEngineWithStructFOT(rs, alias = "")).asInstanceOf[DataFrame])
    }
  } }

  test("scalarSubqueryAsOutputExpressionViaLambdaNonAttributeParam") { evalCodeGensNoResolve {
    v3_4_and_above {
      // assert that using a join to test with is fine even when nested
      val s = sparkSession
      import s.implicits._

      val seq = Seq(0, 1, 2, 3, 4)
      val df = seq.toDF("i") // Force GenericArrayData instead of UnsafeArrayData
      val tableName = "the_I_s_Have_It"
      df.createOrReplaceTempView(tableName)

      // the struct(( sub )).col1 'trick' allows parsing
      //      def sub(tableSuffix: String = "") = s"ii -> struct((select max(i_s$tableSuffix.i) from $tableName i_s$tableSuffix where i_s$tableSuffix.i > identity(ii))).col1"
      def sub(tableSuffix: String = "") = s"ii -> select max(i_s$tableSuffix.i) from $tableName i_s$tableSuffix where i_s$tableSuffix.i > ii"

      val rs = RuleSuite(Id(1, 1), Seq(
        RuleSet(Id(50, 1), Seq(
          Rule(Id(101, 1), ExpressionRule("true"), RunOnPassProcessor(1000, Id(3010, 1),
            OutputExpression("genMax(i * 1)")))
        ))
      ), Seq(LambdaFunction("genMax", sub(), Id(2404,1))))
      val testDF = seq.toDF("i").as("main")
      testDF.collect()
      val resdf = testDF.transform(ruleEngineWithStructFOT(rs))
      try {
        val res = resdf.selectExpr("ruleEngine.result").as[Option[Int]].collect()
        // the o.g. '4' value should return null
        assert(res.count(_.isEmpty) == 1)
        assert(res.flatten.forall(_ == 4))
      } catch {
        case t: Throwable =>
          throw t
      }
    }
  } }

  test("scalarSubqueryAsOutputExpressionViaLambdaNoParam") { evalCodeGensNoResolve {
    v3_4_and_above {
      // in this scenario the lambda is just used to avoid repeating the subquery, pretty much just a join.

      // assert that using a join to test with is fine even when nested
      val s = sparkSession
      import s.implicits._

      val seq = Seq(0, 1, 2, 3, 4)
      val df = seq.toDF("i") // Force GenericArrayData instead of UnsafeArrayData
      val tableName = "the_I_s_Have_It"
      df.createOrReplaceTempView(tableName)

      // the lambda is just an expression, main.i still needed to disambiguate or it silently fails
      def sub(tableSuffix: String = "") = s"select max(i_s$tableSuffix.i) from $tableName i_s$tableSuffix where i_s$tableSuffix.i > main.i"

      val rs = RuleSuite(Id(1, 1), Seq(
        RuleSet(Id(50, 1), Seq(
          Rule(Id(101, 1), ExpressionRule("true"), RunOnPassProcessor(1000, Id(3010, 1),
            OutputExpression("genMax()")))
        ))
      ), Seq(LambdaFunction("genMax", sub(), Id(2404,1))))
      val testDF = seq.toDF("i")
      testDF.collect()
      val resdf = testDF.transform(ruleEngineWithStructFOT(rs)) // uses main default
      try {
        val res = resdf.selectExpr("ruleEngine.result").as[Option[Int]].collect()
        // the o.g. '4' value should return null
        assert(res.count(_.isEmpty) == 1)
        assert(res.flatten.forall(_ == 4))
      } catch {
        case t: Throwable =>
          throw t
      }
    }
  } }


  test("testFlattenResults") {
    doTestFlattenResults()
  }

  test("testSalience") {
    doTestSalience()
  }

  test("testDebug") {
    doTestDebug()
  }

  test("simple engine should work with connect") {
    // engine doesn't have the issue folder does
    val s = sparkSession
    import s.implicits._

    val data = Seq(
      Tuple2("c", 1),
      Tuple2("c", 1),
      Tuple2("c", 1),
      Tuple2("c", 1),
      Tuple2("c", 1),
      Tuple2("c", 1),
      Tuple2("c", 1)
    ).toDF("c", "d")

    val r = data.withColumn("*", ruleEngineRunner( rulesRaw(Seq(
      (ExpressionRule("true"),
        RunOnPassProcessor(1000, Id(1041, 1),OutputExpression(s"named_struct('c', if(d = 2, 'a', 'b'), 'd', d)"))),
      (ExpressionRule("true"),
        RunOnPassProcessor(1000, Id(1041, 1),OutputExpression(s"named_struct('c', if(d = 2, 'a', 'b'), 'd', d)"))),
    ))))
    r.collect()

  }
}
