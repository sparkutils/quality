package org.apache.spark.sql.qualityFunctions

import com.sparkutils.quality.QualityException.qualityException
import com.sparkutils.testing.Testing
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.Block.BlockHelper
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeGenerator, CodegenContext, CodegenFallback, ExprCode, ExprValue}
import org.apache.spark.sql.catalyst.expressions.{Attribute, ExprId, Expression, HigherOrderFunction, LambdaFunction, LeafExpression, NamedExpression, NamedLambdaVariable}
import org.apache.spark.sql.types.DataType

case class NamedLambdaVariableCodeGen(var value: Any)

object LambdaCompilationUtils {

  def copyLambdas(from: CodegenContext, to: CodegenContext): Unit = {
    to.currentLambdaVars = from.currentLambdaVars
  }

  def lambdasFromContext(ctx: CodegenContext): Seq[ExprValue] =
    ctx.currentLambdaVars.flatMap( v => Seq(v._2.value, v._2.isNull)).toSeq

  @deprecated(since = "0.3.0", message = "Spark 4.3 provides it's own compilation approach")
  trait LambdaCompilationHandler {
  }

  val lambdaENV = "quality.lambdaHandlers"

  def getLambdaEnv = com.sparkutils.quality.getConfig(lambdaENV)

  /**
   * Parses lambda handlers from the quality.lambdaHandlers environment variable as a comma separated lambda|fqn=fqn pair.
   * The key can be either a lambda function name used in registerLambdaFunctions or a fully qualified class name
   * referring to a HigherOrderFunction.
   * The value must be a fully qualified class name for a LambdaCompilationHandler (it is suggested you use a top level class).
   * If you wish to disable compilation for a given lambda or HigherOrderFunction use org.apache.spark.sql.qualityFunctions.DoCodegenFallbackHandler
   * You may use your own to re-write compilation for HoF classes that do not provide it but are hotspots.
   * @return
  def envLambdaHandlers(env: String = getLambdaEnv) =
    if ((env eq null) || env.isEmpty)
      Map.empty[String, String]
    else
      env.split(",").map(_.trim).map { s =>
        val bits = s.split("=")
        bits(0).trim -> bits(1).trim
      }.toMap
   */

  /**
   * Combines the defaultLambdaHandlers for a spark version with environment specific overrides
   * @return
   */
  def loadLambdaCompilationHandlers(lambdaHandlers: Map[String, String] = Map.empty): Map[String, Any] =
    Map.empty
/*    lambdaHandlers.map { p =>
      p._1 -> (
        try {
          this.getClass.getClassLoader.loadClass(p._2).newInstance
        } catch {
          case _ : ClassNotFoundException =>
            qualityException(s"$lambdaENV configured handler ${p._1} class ${p._2} cannot be found, please check the configuration")
          case _ : InstantiationException =>
            qualityException(s"$lambdaENV configured handler ${p._1} class ${p._2} has no default constructor, please check the configuration and code")
        }
        )
    }

  def convertToCompilationHandlers(objects: Map[String, Any] = loadLambdaCompilationHandlers()) =
    objects.map{ p =>
      p._1 ->  (
        if ( p._2.isInstanceOf[LambdaCompilationHandler] )
          p._2.asInstanceOf[LambdaCompilationHandler]
        else
          qualityException(s"quality.lambdaHandlers entry ${p._1} does not implement LambdaCompilationHandler")
        )
    }
*/
  def compilationHandlers: Map[String, LambdaCompilationHandler] =
    Map.empty

//  val defaultGen = new DoCodegenFallbackHandler

}

/**
 * Generate code for any FunX including nested, normal doGenCode defaults to codegenfallback
 */
trait FunDoGenCode extends CodegenFallback {

  def processed: Boolean
  def attemptCodeGen: Boolean

  def doActualGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode

  /**
   * Will only be called as a top level Fun1 lambda so there is no outerscope to be used
   * @param ctx
   * @param ev
   * @return
   */
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    doActualGenCode(ctx, ev)
  }

}

