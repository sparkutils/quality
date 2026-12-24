package com.sparkutils.quality.tests

import com.sparkutils.quality._
import com.sparkutils.quality.impl.extension.{FunNRewriteBase, QualitySparkExtension}
import com.sparkutils.quality.tests.TestHandler._
import com.sparkutils.qualityTests.util.ClassicSharedTests
import org.apache.spark.sql.catalyst.expressions.{Alias, CreateArray, Flatten, Literal}
import org.apache.spark.sql.qualityFunctions.FunN
import org.scalatest.BeforeAndAfterAll
import org.scalatest.Matchers.convertToAnyShouldWrapper

import java.util.concurrent.atomic.AtomicBoolean

abstract class UserLambdaFunctionCompilationTestBase extends ClassicSharedTests with BeforeAndAfterAll {

  def doSimpleNested = {

    /**
     * NOTE this can only exercise the code it can't test it's called DoCodeGen properly
     */
    registerLambdaFunctions(Seq(
      LambdaFunction("bottom", "i -> i + 1", Id(1, 3)),
      LambdaFunction("top", "(i, j) -> bottom(i)", Id(1, 3))
    ))
    val s = sparkSession
    import s.implicits._
    val df = sparkSession.sql("select top(1,2)")
    assert(df.as[Integer].collect().head == 2)
  }

  test("runNestedCompilation") { evalCodeGens {
    funNRewrites {
      doSimpleNested
    }
  } }

  def doWithFilterHof: Unit = {
    /**
     * NOTE this can only exercise the code it can't test it's called DoCodeGen properly
     */
    registerLambdaFunctions(Seq(
      LambdaFunction("bottom", "filterB -> filter(filterB, i -> i % 2 = 0)", Id(1, 3)),
      LambdaFunction("top", "a -> bottom(a)", Id(1, 3))
    ))
    val s = sparkSession
    import s.implicits._
    val df = sparkSession.sql("select element_at(top(array(1,2)), 1)")
    assert(df.as[Integer].collect().head == 2)
  }

  test("withDefaultHoF") { evalCodeGens {
    funNRewrites {
      doWithFilterHof
    }
  } }

  // FunNRewriteD needed to allow swapping the config out to test disabling the entire plugin
  lazy val justfunNRewriteD = testPlan(FunNRewriteD, secondRunWithoutPlan = false) _

  test("disabledRewriteNestedArray") { v3_2_and_above { justfunNRewriteD {

    val before = System.getProperty(QualitySparkExtension.disableRulesConf)
    try {
      System.setProperty(QualitySparkExtension.disableRulesConf, FunNRewriteD.className)

      val toarr = LambdaFunction("toarr", "(a, b) -> array(a, b)", Id(1, 2))
      val toarr2 = LambdaFunction("toarr2", "(a, b) -> flatten(array(array(b, a, b), toarr(a,b)))", Id(1, 2))
      registerLambdaFunctions(Seq(toarr, toarr2))

      val s = sparkSession
      import s.implicits._

      val ds = sparkSession.sql("select toarr2(1,2) as o").as[Seq[Int]]

      val a = ds.queryExecution.executedPlan.collect {
        case p => p.expressions.collect {
          case a: Alias if a.name == "o" => a
        }
      }.flatten

      assert(a.size == 1)
      // all rewrites should be disabled, so FunN should be present
      assert(a.head.child match {
        case _: FunN => true
        case _ => false
      })

      val threeUsages = ds.head()
      assert(threeUsages == Seq(2, 1, 2, 1, 2))

    } finally {
      if (before eq null)
        System.clearProperty(QualitySparkExtension.disableRulesConf)
      else
        System.setProperty(QualitySparkExtension.disableRulesConf, before)
    }
  } } }

  test("rewriteNestedArray") { v3_2_and_above { justfunNRewrite {
    val toarr = LambdaFunction("toarr", "(a, b) -> array(a, b)", Id(1,2))
    val toarr2 = LambdaFunction("toarr2", "(a, b) -> flatten(array(array(b, a, b), toarr(a,b)))", Id(1,2))
    registerLambdaFunctions(Seq(toarr, toarr2))

    val s = sparkSession
    import s.implicits._

    val ds = sparkSession.sql("select toarr2(1,2) as o").as[Seq[Int]]

    val a = ds.queryExecution.executedPlan.collect{
      case p => p.expressions.collect {
        case a: Alias if a.name == "o" => a
      }
    }.flatten

    assert(a.size == 1)
    // where both swapped out?
    assert(a.head.child match {
      case f: Flatten if f.children.size == 1 && f.children.head.isInstanceOf[CreateArray] =>
        f.children.head.children match {
          case Seq(a: CreateArray, b: CreateArray) if a.children.size == 3 && b.children.size == 2 =>
            (
              a.children match {
                case Seq(a: Literal, b: Literal, c: Literal) if a.value == 2 && b.value == 1 && c.value == 2 => true
                case _ => false
              }
              ) && (
              b.children match {
                case Seq(a: Literal, b: Literal) if a.value == 1 && b.value == 2 => true
                case _=> false
              }
              )
          case _ => false
        }
      case _ => false
    })

    val threeUsages = ds.head()
    assert(threeUsages == Seq(2,1,2,1,2))
  } } }

}

object TestHandler {
  val calledShouldTransform = new AtomicBoolean(false)
  val calledTransform = new AtomicBoolean(false)

  def reinit(): Unit = {
    calledShouldTransform.set(false)
    calledTransform.set(false)
  }

}

class TestMe() {

}

// only difference is disabled is always evaluated so disabling can be tested
object FunNRewriteD extends FunNRewriteBase {

  override def className = "com.sparkutils.quality.tests.FunNRewriteD"

  def disabled: Boolean = shouldBeDisabled

}