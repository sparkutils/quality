package com.sparkutils.qualityTests

import com.sparkutils.manual.RowId
import com.sparkutils.quality
import com.sparkutils.quality.{IgnoredRuleInt, _}
import com.sparkutils.quality.classicFunctions.{processIfAttributeMissing, validate}
import com.sparkutils.quality.impl.RuleSuiteHelpers.TRUE_INT
import com.sparkutils.quality.impl.types.ruleSuiteResultType
import functions.{ignored_rule, _}
import impl.PackId.packId
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{Column, DataFrame, Encoder, SaveMode}

import java.util.UUID
import com.sparkutils.qualityTests.util.{RowTools, SharedPureConnectTests}
import com.sparkutils.testing.TestUtils.debug
import org.scalatest.Matchers.convertToAnyShouldWrapper

import scala.collection.JavaConverters.mapAsScalaMapConverter
import scala.language.postfixOps

trait BaseFunctionalityShared extends SharedPureConnectTests with RowTools {

  def doTheRuleResultTest(df: DataFrame, toWrite: Int): Unit = {
    val s = sparkSession
    import s.implicits._

    // using a lambda to ensure it works to reduce code duplication
    val l = LambdaFunction("dq_rule_result", "(a, b) -> rule_result(DataQuality, pack_ints(1,1), a, b)", Id(0,0))
    registerLambdaFunctions(Seq(l))

    // count_if not on 2.4
    def count_if(cond: String) = s"aggExpr($cond, inc(), returnSum())"

    val theRule = df.selectExpr(
      count_if("dq_rule_result(pack_ints(52,1), pack_ints(100,1)) == passed()"),
      count_if("rule_result(DataQuality, pack_ints(100, 1), pack_ints(52,1), pack_ints(100,1)) == passed()"),
      count_if("dq_rule_result(pack_ints(152,1), pack_ints(100,1)) == passed()"),
      count_if("dq_rule_result(pack_ints(52,1), pack_ints(10000,1)) == passed()"),
      count_if("dq_rule_result(pack_ints(52,1), null) == passed()")
    )
    val (shouldBeHalfPassed, shouldNotBeFoundSuite, shouldNotBeFoundSet, shouldNotBeFoundRule, hasNulls) = theRule.as[(Long, Long, Long, Long, Long)].head()
    assert(shouldBeHalfPassed == ((toWrite / 2) + 1))

    assert(shouldNotBeFoundSuite == 0)
    assert(shouldNotBeFoundSet == 0)
    assert(shouldNotBeFoundRule == 0)
    assert(hasNulls == 0)
  }

  def doTestRuleResult(): Unit = {
    val rules = genRules(27, 27)

    val toWrite = 1400 // writeRows

    defaultAndForceConnect {
      val df = taddDataQuality(dataFrameLong(toWrite, 27, ruleSuiteResultType, null), rules)

      doTheRuleResultTest(df, toWrite)
    }
  }

  def doTestRuleResultDetails(): Unit = {
    val rules = genRules(27, 27)

    val toWrite = 1400 // writeRows

    val df = taddDataQuality(dataFrameLong(toWrite, 27, ruleSuiteResultType, null), rules)

    doTheRuleResultTest(df.selectExpr("rule_Suite_Result_Details(DataQuality) DataQuality"), toWrite)
    doTheRuleResultTest(df.select(rule_suite_result_details(col("DataQuality")) as "DataQuality"), toWrite)
  }

  def doTestExpressionsWithAggregate(): GeneralExpressionsResult[GeneralExpressionResult] = {
    val rowrs = RuleSuite(Id(11, 2), Seq(RuleSet(Id(21, 1), Seq(
      Rule(Id(40, 3), ExpressionRule("iseven(id)"))
    ))), lambdaFunctions = Seq(LambdaFunction("iseven", "p -> p % 2 = 0", Id(1020, 2))))

    val rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
      Rule(Id(30, 3), ExpressionRule("sum(id)")),
      Rule(Id(31, 3), ExpressionRule("aggExpr(rule_result(DataQuality, pack_ints(11,2), pack_ints(21,1), pack_ints(40,3)) == passed(), inc(), returnSum())"))
    ))))

    import quality.implicits._

    val processed = taddDataQuality(sparkSession.range(1000).toDF(), rowrs).select(expressionRunner(rs,
      renderOptions = Map("useFullScalarType" -> "true"), extraConfig = Map(useLazyCSE -> "true")))

    val firstId = Id(30,3)
    val firstRes = "!!java.lang.Long '499500'\n"
    val res = processed.selectExpr("expressionResults.*").as[GeneralExpressionsResult[GeneralExpressionResult]].head()
    assert(res == GeneralExpressionsResult[GeneralExpressionResult](Id(10, 2), Map(Id(20, 1) -> Map(
      firstId -> GeneralExpressionResult(firstRes, "BIGINT"),
      Id(31, 3) -> GeneralExpressionResult("!!java.lang.Long '500'\n", "BIGINT")
    ))))

    // just to test the forwarder for code compat
    assert(res.ruleSetResults.head._2(firstId).ruleResult == firstRes)

    val gres =
      processed.selectExpr("rule_result(expressionResults, pack_ints(10,2), pack_ints(20,1), pack_ints(31,3)) rr")
        .selectExpr("rr.*")
        .as[GeneralExpressionResult].head()

    val gres2 =
      processed.selectExpr("rule_result(expressionResults, 10,2, 20,1, 31,3) rr")
        .selectExpr("rr.*")
        .as[GeneralExpressionResult].head()

    assert(gres == GeneralExpressionResult("!!java.lang.Long '500'\n", "BIGINT"))

    assert(gres2 == gres)

    val stripped = processed.selectExpr("strip_result_ddl(expressionResults) rr")
    val stripped2 = processed.select(strip_result_ddl(col("expressionResults")) as "rr")
    assert(stripped.select(comparable_maps(col("rr"))).union( stripped2.select(comparable_maps(col("rr"))) ).distinct().count() == 1)

    val strippedRes = stripped.selectExpr("rr.*").as[GeneralExpressionsResultNoDDL].head()
    val expected: Map[VersionedId, Map[VersionedId, String]] =
      Map(Id(20, 1) -> Map(
        Id(30, 3) -> "!!java.lang.Long '499500'\n",
        Id(31, 3) -> "!!java.lang.Long '500'\n")
      )
    strippedRes.getRuleSetResults.asScala shouldBe expected
    assert(strippedRes == GeneralExpressionsResultNoDDL(Id(10, 2), expected))

    val strippedGres = {
      val s = sparkSession
      import s.implicits._
      stripped.select(rule_result(col("rr"), pack_ints(10,2), pack_ints(20,1), pack_ints(Id(31,3))))
        .as[String].head()
    }

    assert(strippedGres == "!!java.lang.Long '500'\n")

    val strippedGres2 = {
      val s = sparkSession
      import s.implicits._
      stripped.select(rule_result(col("rr"), lit(10),lit(2), lit(20),lit(1), lit(31),lit(3)))
        .as[String].head()
    }

    assert(strippedGres2 == strippedGres)

    val strippedGres3 = {
      val s = sparkSession
      import s.implicits._
      stripped.select(rule_result(col("rr"), 10,2, 20,1, 31,3))
        .as[String].head()
    }

    assert(strippedGres3 == strippedGres)

    res
  }

  val resultCheckerCodeGenSize = 1000

  def resultChecker(rs: RuleSuite, overalls: (RuleResult, RuleResult), expected: Seq[RuleResult],
                    seqF: Iterable[RuleResult] => Seq[RuleResult] = _.toSeq,
                    dfF: DataFrame => DataFrame = identity): Unit = evalCodeGens {
    import quality.implicits._

    val base = dfF(sparkSession.range(resultCheckerCodeGenSize).toDF())

    val processed = (
      if (inCodegen) {
        base.repartition(2).write.mode(SaveMode.Overwrite).parquet(outputDir + "/baseResultChecker")
        base.sparkSession.read.parquet(outputDir + "/baseResultChecker")
      } else
        base
    ).select(ruleRunner(rs).as("res"))

    val res = processed.selectExpr("res.*").as[RuleSuiteResult].collect().head
    res.getRuleSetResults.asScala shouldBe res.ruleSetResults
    assert(res.overallResult == overalls._1)
    val rsres = res.ruleSetResults.head._2
    assert(rsres.overallResult == overalls._2)

    seqF(rsres.ruleResults.toSeq.sortBy(_._1.id).map(_._2)) shouldBe expected
  }

}



class BaseFunctionalityTest extends SharedPureConnectTests with RowTools with BaseFunctionalityShared {

  test("flattenResultsTest") { evalCodeGensNoResolve {
    val rules = genRules(27, 27)
    val rulecount = rules.ruleSets.map( s => s.rules.size).sum

    val toWrite = 1 // writeRows

    val df = taddDataQuality(dataFrameLong(toWrite, 27, ruleSuiteResultType, null), rules)

    val exploded = df.select(expr("*"), expr("explode(flattenResults(DataQuality))").as("struct")).select("struct.*")
    val exploded2 = df.select(expr("*"), explode(flatten_results(col("DataQuality"))).as("struct")).select("struct.*")
    assert(exploded.union(exploded2).distinct().count() == exploded.distinct().count())

    // verify fields are there
    assert(!exploded.select("ruleSuiteId", "ruleSuiteVersion", "ruleSuiteResult", "ruleSetResult", "ruleSetId", "ruleSetVersion", "ruleId", "ruleVersion", "ruleResult").isEmpty, "Flattened fields should be present")

    // it's sufficient to run the results for this test, if it can't be encoded it will throw on count
    assert(rulecount * (toWrite + 1) == exploded.count(), "exploded count size was unexpected")
  } }

  // TODO coalesce etc.
  test("flattenResultsWithMissingTest") { classicOnly { evalCodeGensNoResolve {
    val rules = genRules(27, 27)
    val rulecount = rules.ruleSets.map( s => s.rules.size).sum

    val toWrite = 1 // writeRows

    val dfl = dataFrameLong(toWrite, 27, ruleSuiteResultType, null)
    // make sure it's not messing up parsing in the basic rule only case
    val missing = processIfAttributeMissing(rules, ruleSuiteResultType)
    // in this case we should validate only after any coalesceIfAttributesMissing[Disable] is removed
    val (errors, _) = validate(dfl, missing)

    val df = taddDataQuality(dfl, missing)

    // fails on 3.2 when the deserializer is not evaluated by spark before use
    val exploded = df.select(expr("*"), expr("explode(flattenResults(DataQuality))").as("struct")).select("struct.*")//.select("*","struct.*")
    // works on 3.2
    //    val exploded = df.select(expr("*"), expr("flattenResults(DataQuality)").as("flattened")).select(expr("explode(flattened)").as("struct")).select("struct.*")

    //println(exploded.queryExecution)
    //exploded.show(84)

    // verify fields are there
    assert(!exploded.select("ruleSuiteId", "ruleSuiteVersion", "ruleSuiteResult", "ruleSetResult", "ruleSetId", "ruleSetVersion", "ruleId", "ruleVersion", "ruleResult").isEmpty, "Flattened fields should be present")

    // it's sufficient to run the results for this test, if it can't be encoded it will throw on count
    assert(rulecount * (toWrite + 1) == exploded.count(), "exploded count size was unexpected")
  } } }

  test("verifyResultExprDSL") {  evalCodeGens {
    assert(sparkSession.range(1).selectExpr("passed() p", "soft_failed() s", "disabled_rule() d", "failed() f", "ignored_rule() i")
      .select(expr("*"), passed as "p1", soft_failed as "s1", disabled_rule as "d1", failed as "f1", ignored_rule as "i1")
      .filter("p1 = p and s1 = s and d1 = d and f1 = f and i1 = i").count() == 1)
  }}

  test("longPairEqual") { evalCodeGens {
    val s = sparkSession
    import s.implicits._
    val (seq, ceq) = sparkSession.range(1).selectExpr("120 a_lower", "304 a_higher", "120 b_lower", "304 b_higher").
      select(expr("long_pair_equal('a','b') seq"), long_pair_equal("a","b") as "ceq").as[(Boolean, Boolean)].head()

    assert(ceq)
    assert(seq)
  }}

  // probabilityIn is covered by bloomtests, flatten by explodeResultsTest
  test("verifySimpleExprs") { evalCodeGens {

//    val log = LogManager.getLogger("Dummy")
//    log.error("OIOIOIO")

    val orig = UUID.randomUUID()
    val uuid = orig.toString
    val ModifiedString = new UUID(orig.getMostSignificantBits, orig.getLeastSignificantBits + 1).toString

    val TestId = RowId(1, 2)
    val id = Id(1024, 9084)
    val Packed = packId(id)

    val starter = sparkSession.range(1,500).selectExpr("cast(id as int) as id").selectExpr("*","failed() * id as a",
      "passed() * id as b", "softFailed() * 1 as c", "disabledRule() as dis", "ignored_rule() as ignored")
    val df = starter.selectExpr("*", "packInts(1024 * id, 9084 * id) as d", "cast(softFail( (1 * id) > 2 ) as int) as e", s"longPairFromUUID('$uuid') as fparts").
      selectExpr("*", "rngUUID(longPairFromUUID(uuid())) throwaway").
      selectExpr("*", "rngUUID(named_struct('lower', fparts.lower + id, 'higher', fparts.higher)) as f"," longPair(`id` + 0L, `id` + 1L) as rowid", "unpack(d) as g", "probability(1000) as prob",
        "as_uuid(fparts.lower + id, fparts.higher) as asUUIDExpr"
      ).select(expr("*"), unpack(col("d")) as "g2", as_uuid(expr("fparts.lower + id"), expr("fparts.higher")).as("asUUIDCol"))

    val s = sparkSession
    import s.implicits._
    val unpackCheck = df.selectExpr("g", "g2").as[((Int, Int), (Int, Int))].head()
    assert(unpackCheck._1 == unpackCheck._2)

    df.drop("g2").write.mode(SaveMode.Overwrite).parquet(outputDir + "/simpleExprs")
    val re = sparkSession.read.parquet(outputDir + "/simpleExprs")
    val res = re.as[SimpleRes].orderBy(col("id").asc).head()
    assert(res match {
      case SimpleRes(1, FailedInt, PassedInt, SoftFailedInt, Packed, SoftFailedInt, DisabledRuleInt, IgnoredRuleInt, ModifiedString, _, TestId, id, 0.01, ModifiedString, ModifiedString) => true
      case _ => false
    })
    val revres = re.as[SimpleRes].orderBy(col("id").desc).head()
    assert(revres match {
      case SimpleRes(_, _, _, -1, _, 1, _, _, _, _, _, _, _, _, _) => true
      case _ => false
    })
  }}

  test("typeCheckFlatten") { evalCodeGens {
    doTypeCheck("flattenResults(1)", Seq("cannot resolve", "overallResult","however, 1 is of int type"))
  }}

  test("typeCheckPackInts") { evalCodeGens {
    val tests = Seq("cannot resolve", "requires int type","however, a is of string type")
    doTypeCheck("packInts(1, 'a')", tests :+ "parameter 2") // argument for <3.4
    doTypeCheck("packInts('a', 1)", tests :+ "parameter 1")
  }}

  test("typeCheckProbability") { evalCodeGens {
    val tests = Seq("cannot resolve", "requires (int or bigint) type")
    doTypeCheck("probability('a')", tests :+ "however, a is of string type")
    doTypeCheck("probability(1.02)", tests :+ "however, 1.02 is of decimal(3,2) type") // NB will be double in Spark 3.0
    doTypeCheck(probability(lit(1.02)), tests :+ "however, 1.02 is of double type") // double as the lit input is a double
  }}

  def doTypeCheck(eval: String, containsTests: Seq[String]) : Unit =
    doTypeCheck(expr(eval), containsTests)

  def doTypeCheck(expr: Column, containsTests: Seq[String]) : Unit = {
    val df = dataFrameLong(writeRows, 27, ruleSuiteResultType, null)

    var failed = false
    try {
      val exploded = df.select(expr)
      exploded.count()
      failed = true
    } catch {
      case t: Throwable =>
        // 3.4 upper cases types, has "" for values (and wraps types with them) without '' for inner strings, swaps argument for parameter and
        // drops the Big Decimal BD type suffix
        val msg = t.getMessage.toLowerCase.replaceAll("argument","parameter").replaceAll("'", "").
          replaceAll("\"","").replaceAll("bd","")
        containsTests.foreach{
          test =>
            assert(msg.contains(test) ||
              // 2/3 uses d on the end
              msg.contains(test.replaceAll("1.02", "1.02d")) ||
              // 3.4 uses the expression not the name
              msg.contains(test.replaceAll("overallResult","flattenresultsexpression(1)")) ||
              // 3.4 rc4 changes type syntax
              msg.contains(test.replaceAll("requires","requires the")) ||
              msg.contains(test.replaceAll("however,","however").replaceAll("type","").
                replaceAll("is of","has the type").trim()) ||
              // 4 has second paramter
              msg.contains(test.replaceAll("parameter 2","second parameter").
                replaceAll("parameter 1","first parameter")
              )
            )
        }
    }
    if (failed) {
      fail("Should have thrown")
    }
  }

  test("positiveProbResults") { doSimpleOverallEval(simplePassedProbabilityRule, Passed) }

  test("negativeProbResults") { doSimpleOverallEval(simpleFailedProbabilityRule, Failed) }

  test("positiveProbResultsOverridden") { doSimpleOverallEval(simplePassedProbabilityRule.withProbablePass(0.95), Failed) }

  test("negativeProbResultsOverridden") { doSimpleOverallEval(simpleFailedProbabilityRule.withProbablePass(0.5), Passed) }

  val simpleDisabledRule = RuleSuite(Id(1,1), Seq(
    RuleSet(Id(50, 1), Seq(
      Rule(Id(100, 1), ExpressionRule("disabledRule()"))
    ))
  ))

  test("disabledOverallShouldBePassed") { doSimpleOverallEval(simpleDisabledRule, Passed) }

  val simplePrimitiveButNotLiteralRule = RuleSuite(Id(1,1), Seq(
    RuleSet(Id(50, 1), Seq(
      Rule(Id(100, 1), ExpressionRule("-1657899192881000L")),
      Rule(Id(101, 1), ExpressionRule("-4")), // repeat of simpleDisabledRule really
      Rule(Id(102, 1), ExpressionRule("false")),
      Rule(Id(102, 1), ExpressionRule("cast(-1.32 as float)")),
      Rule(Id(102, 1), ExpressionRule("cast(-2 as short)")),
      Rule(Id(102, 1), ExpressionRule("cast(-2 as byte)")),
      Rule(Id(102, 1), ExpressionRule("cast(-1.32 as double)"))
    ))
  ))

  test("oddBoxingIssueShouldRun") { doSimpleOverallEval(simplePrimitiveButNotLiteralRule, null) } // we don't care about the result

  def doSimpleOverallEval(ruleSuite: RuleSuite, expected: RuleResult): Unit =  evalCodeGens {
    import com.sparkutils.quality.implicits._
    import frameless._

    val df = {
      val s = sparkSession
      import s.implicits._ // can't have it use these defaults or it fails on versionedid and friends
      sparkSession.createDataset(Seq(1)).toDF()
    }
    val res = df.transform(taddDataQualityF(ruleSuite)).select("DataQuality.*").as[RuleSuiteResult].collect()
    if (expected ne null) {
      assert(res.head.overallResult == expected)
    }

    implicit val enc = TypedExpressionEncoder[(RuleResult, RuleSuiteResultDetails)]

    val res2 = df.transform(taddOverallResultsAndDetailsF(ruleSuite)).select("DQ_overallResult", "DQ_Details").as[(RuleResult, RuleSuiteResultDetails)].collect()
    assert(res2.head._1 == res.head.overallResult)
    assert(res2.head._2 == res.head.details)
    res.head.details.getRuleSetResults.asScala shouldBe res.head.details.ruleSetResults
  }

  test("testComparableResults") { evalCodeGensNoResolve {
    val rules = genRules(27, 27)
    val rulecount = rules.ruleSets.map( s => s.rules.size).sum

    val toWrite = 1 // writeRows

    val df = taddDataQuality(dataFrameLong(toWrite, 27, ruleSuiteResultType, null), rules).cache()
    val df2 = taddDataQuality(dataFrameLong(toWrite, 27, ruleSuiteResultType, null), rules).cache()

    // should fail
    try {
      (df union df2).distinct().head()//show
      fail("Is assumed to fail as spark doesn't order maps")
    } catch {
      case t: Throwable =>
        assert(t.getMessage.toLowerCase.contains("map type"))
    }

    // can't resolve DataQuality here, manages quite nicely on it's own
    val comparable = df.selectExpr("*", "comparableMaps(DataQuality) compDQ").drop("DataQuality")
    val comparable2 = df2.select(expr("*"), comparable_maps(col("DataQuality")).as("compDQ")).drop("DataQuality")

    //comparable.show
    val unioned = (comparable union comparable2).distinct()

    unioned.head()
    assert(unioned.count() == df.count())
  }}

  test("testComparableResultsDifferentKeysAndMapValue") { evalCodeGensNoResolve {
    val s = sparkSession
    import s.implicits._

    def doCheck[T: Encoder](seq: Seq[T], thereCanBeOnlyOne: Boolean = false): Unit = {
      val df = seq.toDS()
      val df2 = seq.toDS()

      // should fail
      try {
        (df union df2).distinct().head()
        fail("Is assumed to fail as spark doesn't order maps")
      } catch {
        case t: Throwable =>
          classicOnly {
            assert(t.getMessage.toLowerCase.contains("map type"))
          }
          connectOnly {
            assert(t.getMessage.toLowerCase.contains("the feature is not supported") || t.getMessage.toLowerCase.contains("map<int, int>"))
          }
      }

      // can't resolve DataQuality here, manages quite nicely on it's own
      val comparable = df.selectExpr("comparableMaps(value) v")
      val comparable2 = df2.select(comparable_maps(col("value")).as("v"))

      //comparable.show
      val unioned = (comparable union comparable2).distinct()

      unioned.head() // called for side effect
      if (thereCanBeOnlyOne)
        assert(unioned.count() == 1)
      else
        assert(unioned.count() == df.count())

      debug(unioned.sort("v").show())
    }

    // arrays
    doCheck(Seq(Holder(Map(Seq(1,2) -> 1, Seq(2,1) -> 2 )), Holder(Map(Seq(2,1) -> 1, Seq(3,1) -> 1 ))))
    doCheck(Seq(Holder(Map(Seq(1,2) -> 1, Seq(2,1) -> 1 )), Holder(Map(Seq(2,1) -> 1, Seq(1,2) -> 1 ))), true)
    doCheck(Seq(Holder(Map(Seq(1,2) -> 1, Seq(2) -> 2 )), Holder(Map(Seq(2) -> 1, Seq(3,1) -> 1 ))))
    // maps -- connect/arrow can't deal with it, calling .as[T] does not work TODO figure out which?
    classicOnly {

      doCheck(Seq(Holder(Map(Map(1 -> 2, 2 -> 2) -> 1, Map(3 -> 2, 4 -> 2) -> 1)), Holder(Map(Map(2 -> 1, 1 -> 2) -> 1)))) // 2 -> 2 is different
      doCheck(Seq(Holder(Map(Map(1 -> 2, 2 -> 2) -> 1)), Holder(Map(Map(2 -> 1, 1 -> 2) -> 1)))) // 2 -> 2 is different
      doCheck(Seq(Holder(Map(Map(1 -> 2, 2 -> 1) -> 1)), Holder(Map(Map(2 -> 1, 1 -> 2) -> 1))), true)

    }

    // map value
    doCheck(Seq(Holder(Map(1 -> Map(1 -> 2, 2 -> 2))), Holder(Map(1 -> Map(2 -> 1, 1 -> 2))))) // 2 -> 2 is different
    doCheck(Seq(Holder(Map(1 -> Map(1 -> 2, 2 -> 1))), Holder(Map(1 -> Map(2 -> 1, 1 -> 2)))), true)
    // structs
    doCheck(Seq(Holder(Map(TestIdLeft(1, 2) -> 1)), Holder(Map(TestIdLeft(2, 1) -> 1))))
    doCheck(Seq(Holder(Map(TestIdLeft(1, 2) -> 1, TestIdLeft(2, 2) -> 1)), Holder(Map(TestIdLeft(2, 1) -> 1, TestIdLeft(3, 2) -> 1))))
    doCheck(Seq(Holder(Map(TestIdLeft(1, 2) -> 1)), Holder(Map(TestIdLeft(1, 2) -> 1))), true)
    // struct with map
    val map = Map(1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4)

    doCheck(Seq(Holder(NestedStruct(1, Map(12 -> MapArray(Seq(map))))), Holder(NestedStruct(1, Map(1 -> MapArray(Seq(map)))))))
    doCheck(Seq(Holder(NestedStruct(1, Map(1 -> MapArray(Seq(map))))), Holder(NestedStruct(1, Map(1 -> MapArray(Seq(map)))))), true)
  }}

  test("testCompareWithArrays") { evalCodeGensNoResolve {
    // testComparableResult does a test against the DQ results so hits nested maps and structs,
    // but there aren't arrays there so that code isn't tested

    val map = Map(1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4)

    val ma1 = MapArray(Seq(map))
    val ma2 = MapArray(Seq(map))
    val s = sparkSession
    import s.implicits._
    val ds1 = Seq(ma1, ma2).toDS()
    val ds2 = Seq(ma1, ma2).toDS()

    // should fail
    try {
      (ds1 union ds2).distinct().head()
      fail("Is assumed to fail as spark doesn't order maps")
    } catch {
      case t: Throwable =>
        assert(t.getMessage.toLowerCase.contains("map type"))
    }

    // can't resolve DataQuality here, manages quite nicely on it's own
    val comparable = ds1.toDF().selectExpr("comparableMaps(seq) comp").drop("seq")
    val comparable2 = ds2.toDF().selectExpr("comparableMaps(seq) comp").drop("seq")

    //comparable.show
    val unioned = (comparable union comparable2).distinct()

    unioned.head()
    assert(unioned.count() == 1) // because all 4 are identical
  }}

  test("testCompareWithArraysOrderingAndReverse") { evalCodeGensNoResolve {
    // verifies it works in a sort

    val map = Map(1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4)
    val maps = (0 to 4).map(i => map.mapValues(_ * i))

    val s = sparkSession
    import s.implicits._
    val ds = maps.reverse.map(m => MapArray(Seq(m.toMap))).toDS()
    ds.head()

    // should fail
    try {
      ds.sort("seq").head()
      fail("Is assumed to fail as spark doesn't order maps")
    } catch {
      case t: Throwable =>
        assert(t.getMessage.contains("data type mismatch"))
    }

    // can't resolve DataQuality here, manages quite nicely on it's own
    val comparable = ds.toDF().selectExpr("comparableMaps(seq) seq")

    val sorted = comparable.sort("seq").selectExpr("reverseComparableMaps(seq) seq").as[MapArray]
    sorted.head()
    sorted.collect().zipWithIndex.foreach{
      case (map,index) =>
        assert(map.seq(0) == maps(index).toMap) // because all 4 are identical
    }

    val sorted2 = comparable.sort("seq").select(reverse_comparable_maps(col("seq")).as("seq")).as[MapArray]
    sorted2.collect().zipWithIndex.foreach{
      case (map,index) =>
        assert(map.seq(0) == maps(index).toMap) // because all 4 are identical
    }
  }}

  test("testCompareWithStructsReverseAndNested") { evalCodeGensNoResolve {

    val map = Map(1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4)
    val maps = (0 to 4).map(i => map.mapValues(_ * i))

    val s = sparkSession
    import s.implicits._
    val ds = maps.reverse.map(m => NestedMapStruct(NestedStruct(m.head._1, Map( m.head._1 -> MapArray(Seq(m.toMap)))))).toDS()
    ds.head()

    // should fail
    try {
      ds.sort("nested").head()
      fail("Is assumed to fail as spark doesn't order maps")
    } catch {
      case t: Throwable =>
        assert(t.getMessage.contains("data type mismatch"))
    }

    // can't resolve DataQuality here, manages quite nicely on it's own
    val comparable = ds.toDF().selectExpr("comparableMaps(nested) seq")

    val sorted = comparable.sort("seq").selectExpr("reverseComparableMaps(seq) nested").as[NestedMapStruct]
    sorted.head()
    sorted.collect().zipWithIndex.foreach {
      case (struct, index) =>
        assert(struct.nested.nested.head._2.seq(0) == maps(index).toMap) // because all 4 are identical

    }

  }}

  test("scalarSubqueryAsTrigger") { evalCodeGensNoResolve {
    v3_4_and_above {
      // assert that using a join to test with is fine even when nested
      val s = sparkSession
      import s.implicits._
      val seq = Seq(0, 1, 2, 3, 4)
      val df = seq.toDF("i") // Force GenericArrayData instead of UnsafeArrayData
      val tableName = "the_I_s_Have_It"
      df.createOrReplaceTempView(tableName)

      def sub(comp: String = "> 2", tableSuffix: String = "") = s"exists(select 0 from $tableName i_s$tableSuffix where i_s$tableSuffix.i $comp)"

      val baseline = sparkSession.sql(s"select struct(${sub()}).col1 is not null")
      assert(!baseline.isEmpty)
      assert(baseline.as[Boolean].head())

      val rs = RuleSuite(Id(1, 1), Seq(
        RuleSet(Id(50, 1), Seq(
          Rule(Id(100, 1), ExpressionRule(sub("> main.i and i_s.i < 3"))),
          Rule(Id(101, 1), ExpressionRule(sub("> main.i")))
        ))
      ))
      val testDF = seq.toDF("i").as("main")
      testDF.collect()
      val resdf = addDataQuality(testDF, rs)
      try {
        val res = resdf.selectExpr("DataQuality.overallResult").as[Int].collect()
        assert(res.filterNot(_ == PassedInt).length == 3) // 1 with just 101 above, 3 fail with 100 as well
      } catch {
        case t: Throwable =>
          throw t
      }
    }
  }}

  test("functionParameterSizes") { try {
    sparkSession.sql("select inc(1,34,3243,666)")
    fail("Should have thrown")
  } catch {
    case e: Throwable if e.getMessage.contains("counts are 1, 0, 2") => ()
  }}

  test("testRuleResult") {
    doTestRuleResult()
  }

  test("testRuleResultDetails") {
    doTestRuleResultDetails()
  }

  test("testExpressionsWithAggregate") {
    doTestExpressionsWithAggregate()
  }

  test("testExpressionsWithFields") { evalCodeGensNoResolve {
    val rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
      Rule(Id(30, 3), ExpressionRule("a")),
      Rule(Id(31, 3), ExpressionRule("b")),
      Rule(Id(32, 3), ExpressionRule("c"))
    ))))

    import quality.implicits._

    defaultAndForceConnect {
      val processed = sparkSession.sql("select 'a' a, 'b' b, null c").select(
        typedExpressionRunner(rs, ddlType = "STRING"))

      val res = processed.selectExpr("expressionResults.*").as[GeneralExpressionsResult[String]].head()
      assert(res == GeneralExpressionsResult[String](Id(10, 2), Map(Id(20, 1) -> Map(
        Id(30, 3) -> "a",
        Id(31, 3) -> "b",
        Id(32, 3) -> null
      ))))

      val s = sparkSession
      import s.implicits._
      val gres =
        processed.selectExpr("rule_result(expressionResults, pack_ints(10,2), pack_ints(20,1), pack_ints(31,3)) rr")
          .as[String].head()
      assert(gres == "b")
    }
  }}

  test("updateFields") { evalCodeGens {
    val s = sparkSession
    import s.implicits._

    val og = sparkSession.range(1).selectExpr("named_struct('a', 1, 'b', named_struct('c', 4, 'd', named_struct('e', 'wot')), 'f', 'string', 'g', 134) s")
    def assertsbc(df: DataFrame, expected: Int, expectedString: String) = {
      assert(df.select("s.b.c").as[Int].head() == expected)
      assert(df.select("s.b.d.e").as[String].head() == expectedString)
    }

    assertsbc(og, 4, "wot")

    val updated = og.select(update_field(col("s"), ("b.c", lit(40)), ("b.d.e", lit("mate"))) as "s")
    assertsbc(updated, 40, "mate")

    // b.d.e doesn't work as it'd force d to be empty.
    val schema = updated.selectExpr("drop_field(s, 'b.d')").schema
    val b = schema.fields(0).dataType.asInstanceOf[StructType].fields(1).dataType.asInstanceOf[StructType].fields
    assert(b.length == 1)
    assert(b.apply(0).name == "c")

    val schema2 = updated.selectExpr("drop_field(s, 'b.d', 'f', 'g')").schema
    val b2 = schema2.fields(0).dataType.asInstanceOf[StructType].fields(1).dataType.asInstanceOf[StructType].fields
    assert(b2.length == 1)
    assert(b2.apply(0).name == "c")

    assert(schema2.fields(0).dataType.asInstanceOf[StructType].fields.length == 2)
  }}

  test("checkMinimumLengthWorks") {
    try {
      sparkSession.range(1).selectExpr("hash_with()").head()
      fail("should have thrown")
    } catch {
      case t: Throwable if t.getMessage.contains("A minimum of 2 parameters is required") =>
        ()
    }}

  test("softFail") { resultChecker(
    rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
      Rule(Id(30, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize)")),
      Rule(Id(31, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize)")),
      Rule(Id(32, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize )"))
    )))), (Passed,Passed), Seq.fill(3)(SoftFailed))
  }

  test("failedOnOne") {
    resultChecker(
      rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
        Rule(Id(30, 3), ExpressionRule(s"id > 5 * $resultCheckerCodeGenSize")),
        Rule(Id(31, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize)")),
        Rule(Id(32, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize)"))
      )))), (Failed, Failed), Seq(Failed, SoftFailed, SoftFailed))
  }

  test("probabilityOnThree") { resultChecker(
    rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
      Rule(Id(30, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize)")),
      Rule(Id(31, 3), ExpressionRule(s"softFail(id > 5 * $resultCheckerCodeGenSize)")),
      Rule(Id(32, 3), ExpressionRule("85.0"))
    )))), (Passed, Passed), Seq(SoftFailed, SoftFailed, Probability(85)))
  }

  test("disabled") {
    resultChecker(
      rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
        Rule(Id(30, 3), ExpressionRule("'disabled'")),
        Rule(Id(31, 3), ExpressionRule("'disabledrule'")),
        Rule(Id(32, 3), ExpressionRule("-2"))
      )))), (Passed, Passed), Seq(DisabledRule, DisabledRule, DisabledRule))
  }

  test("ignored") {
    resultChecker(
      rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
        Rule(Id(30, 3), ExpressionRule("'ignored'")),
        Rule(Id(31, 3), ExpressionRule("'ignoredrule'")),
        Rule(Id(32, 3), ExpressionRule("-3"))
      )))), (Passed, Passed), Seq(IgnoredRule, IgnoredRule, IgnoredRule))
  }

  test("if_relevant") {
    // #136 - if_relevant(filter, cond) => if(filter, if(cond, passed, failed), ignored)
    // resultChecker asserts on a single (arbitrary, due to repartition) row, so each
    // rule must produce the same result for every id in 0..999
    // Rule 30: filter=false for all ids -> IgnoredRule
    // Rule 31: filter=true, cond=true for all ids -> Passed
    // Rule 32: filter=true, cond=false for all ids -> Failed
    // Rule 33: filter null -> Failed
    // Rule 34: filter=true, cond null -> Failed
    // Rules 35-38 cover non-boolean inputs: both filter and cond go through
    // anyToRuleResultInt, so the string/int encodings accepted there must work
    // in either position (one of each kind is enough).
    // Rule 35: cond='true' string -> Passed
    // Rule 36: cond='passed' string -> Passed
    // Rule 37: filter='true' string, cond='failed' string -> Failed
    // Rule 38: cond='ignored' string -> passes the rule result through -> IgnoredRule
    // Rule 39: other conds should flow through
    // Rule 40: numeric value check
    // Rule 41: numeric negative check
    resultChecker(
      rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
        Rule(Id(30, 3), ExpressionRule(s"if_relevant(id > 5 * $resultCheckerCodeGenSize, id > 0)")),
        Rule(Id(31, 3), ExpressionRule("if_relevant(id >= 0, id >= 0)")),
        Rule(Id(32, 3), ExpressionRule("if_relevant(id >= 0, id < 0)")),
        Rule(Id(33, 3), ExpressionRule("if_relevant(cast(null as boolean), id > 0)")),
        Rule(Id(34, 3), ExpressionRule("if_relevant(true, cast(null as boolean))")),
        Rule(Id(35, 3), ExpressionRule("if_relevant(id >= 0, 'true')")),
        Rule(Id(36, 3), ExpressionRule("if_relevant(id >= 0, 'passed')")),
        Rule(Id(37, 3), ExpressionRule("if_relevant('true', 'failed')")),
        Rule(Id(38, 3), ExpressionRule("if_relevant(id >= 0, 'ignored')")),
        Rule(Id(39, 3), ExpressionRule("if_relevant(id >= 0, disabled_rule())")),
        Rule(Id(40, 3), ExpressionRule("if_relevant(1, id >= 0)")),// use id to force evaluation
        Rule(Id(41, 3), ExpressionRule("if_relevant(0, id >= 0)")),
      )))), (Failed, Failed), Seq(IgnoredRule, Passed, Failed, Failed, Failed,
        Passed, Passed, Failed, IgnoredRule, DisabledRule, Passed, IgnoredRule))

    evalCodeGens {
      val s = sparkSession
      import s.implicits._
      val res = s.sql("select 1 id").select(
        if_relevant(col("id") >= 0, col("id") >= 0),
        if_relevant(col("id") >= 0, disabled_rule)
      ).as[(Int, Int)].head()

      res shouldBe (TRUE_INT, DisabledRuleInt)
    }
  }

  test("mixedIgnore") {
    resultChecker(
      rs = RuleSuite(Id(10, 2), Seq(RuleSet(Id(20, 1), Seq(
        Rule(Id(30, 3), ExpressionRule(s"softFail(id > 6 * $resultCheckerCodeGenSize)")),
        Rule(Id(31, 3), ExpressionRule("'Passed'")),
        Rule(Id(32, 3), ExpressionRule("'disabled'"))
      )))), (Passed, Passed), Seq(SoftFailed, Passed, DisabledRule))
  }

  test("softShouldShowPassed") { evalCodeGens {
    val rs =
      RuleSuite(Id(101, 1), List(RuleSet(Id(101, 1), List(
        Rule(Id(202, 2), ExpressionRule(s"""softFail(
      case
      when isnotnull (f1) then true
      else false
      end)""" )),
        Rule(Id(202, 4), ExpressionRule(s"""softFail(
      case
      when isnotnull (a) then true
      else false
      end)""" )),
        Rule(Id(202, 5), ExpressionRule(s"""softFail(
      case
      when isnotnull (b) then true
      else false
      end)""" )),
        Rule(Id(202, 6), ExpressionRule(s"""softFail(
      case
      when isnotnull (c) then true
      else false
      end)""" )),
        Rule(Id(202, 7), ExpressionRule(s"""softFail(
      case
      when isnotnull (p) then true
      else false
      end)""" )),
        Rule(Id(203, 8), ExpressionRule(s"""softFail(
      case
      when isNull (a) then false
      when((length(a) > 0) and (length(a) <= 1000))
      then
      true
      else false
      end)""" )),
        Rule(Id(208, 9), ExpressionRule(s"""softFail(
      case
      when isnull (p) then true
      when p not in('44') then
      true
      else false
      end)""" )),
        Rule(Id(204, 10), ExpressionRule(s"""softFail(
      case
      when isnull (f1) then true
      when isnotnull (cast(f1 as Long)) then true
      else false
      end)""" ))))))

    val data = {
      val s = sparkSession
    import s.implicits._

      Seq[(Int, String, String, String, String)](
        (123, "a1", "b1", "c1", null),
        (null.asInstanceOf[Int], "a1", "b1", null, "p1"),
        (123, null, "b1", "c1", "p1"),
        (null.asInstanceOf[Int], "", null, "c1", "p1")
      ).toDF("f1", "a", "b", "c", "p")
    }

    val rdf = data.withColumn("dq", ruleRunner(rs))

    import implicits._

    val res = rdf.selectExpr("dq.*").as[RuleSuiteResult].collect()
    res.foreach{
      r =>
        r.ruleSetResults.foreach {
          case (v,r) =>
            r.getRuleResults.asScala shouldBe r.ruleResults
        }
    }

    assert(res.forall(_.overallResult == Passed))
    res.forall(_.ruleSetResults.head._2.overallResult == Passed)
    val sres = res.map(_.ruleSetResults.head._2.ruleResults.values.groupBy(identity).mapValues(_.size).toMap).toSeq
    assert(sres == Seq(
      Map(Passed -> 7, SoftFailed -> 1),
      Map(Passed -> 7, SoftFailed -> 1),
      Map(Passed -> 6, SoftFailed -> 2),
      Map(Passed -> 6, SoftFailed -> 2)
    ))
  } }

  // would pass is covered by BooleanGrouperTest for compilation only, this test covers evals
  test("would_pass behaviour should make sense") {
    forceInterpreted {
      val s = sparkSession
      import s.implicits._
      s.sql("select would_pass(1)").as[Boolean].head() shouldBe true
      s.sql("select would_pass(null)").as[Boolean].head() shouldBe false
      s.sql("select would_pass('failed')").as[Boolean].head() shouldBe false
      s.sql("select would_pass('ignored')").as[Boolean].head() shouldBe false
    }
  }

}

object Holder {
  var res: String = ""
}

case class Holder[T](value: T)

case class MapArray(seq: Seq[Map[Int, Int]])

case class NestedStruct(field: Int, nested: Map[Int, MapArray])
case class NestedMapStruct( nested: NestedStruct)

case class TestIdLeft(left_lower: Long, left_higher: Long)
case class TestIdRight(right_lower: Long, right_higher: Long)

case class SimpleRes(id: Int, a: Int, b: Int, c: Int, d: Long, e: Int, dis: Int, ignored: Int, f: String, throwaway: String, rowId: RowId, g: Id, prob: Double, asUUIDExpr: String, asUUIDCol: String)
