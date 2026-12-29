package org.apache.spark.sql.qualityFunctions

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.codegen.Block.BlockHelper
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.{Expression, HigherOrderFunction, NamedLambdaVariable}
import org.apache.spark.sql.types.DataType


/**
 * Lambda function with multiple args, typically created with a placeholder AtomicRefExpression args
 *
 * @param arguments Evaluated to provide input to the function lambda
 * @param function the actual lambda function
 * @param name the lambda name when available
 */
case class FunN(arguments: Seq[Expression], function: Expression, name: Option[String] = None,
                processed: Boolean = false, attemptCodeGen: Boolean = false, usedAsLambda: Boolean = false)
  extends Binder with CodegenFallback with SeqArgs with FunDoGenCode {

  /* #71 - default just checks arguments, but FunNRewrite will take the actual function so it's possible
      it is nullable. ArrayAggregate for example (hit on Databricks) argument.nullable || finish.nullable
      only the argument part is covered by default HOF nullable.
   */
  override def nullable: Boolean = super.nullable || function.nullable

  override def prettyName: String = name.getOrElse(super.prettyName)

  override def eval(inputRow: InternalRow): Any = {
    // set up the variable to be evaluated
    elementVars.zip(arguments).foreach{ case (element, expr) =>
      val r = expr.eval(inputRow)
      element match {
        case nlv: NamedLambdaVariable => nlv.value.set(r)
      }
    }

    lambdaFunction.eval(inputRow)
  }

  override def checkInputDataTypes(): TypeCheckResult = TypeCheckResult.TypeCheckSuccess

  override def dataType: DataType = function.dataType

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(newChildren.dropRight(1), newChildren.last)

  /**
   * Called from an initial doGenCode and then by processLambda
   * @param ctx
   * @param ev
   * @return
   */
  def doActualGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.references += this
    val args = arguments.map(_.genCode(ctx))

    ctx.withLambdaVars(elementVars.map(_.asInstanceOf[NamedLambdaVariable]), nlvs => {
      val fun = lambdaFunction.genCode(ctx)
      val javaType = CodeGenerator.javaType(lambdaFunction.dataType)
      val boxed = CodeGenerator.boxedType(lambdaFunction.dataType)

      val argSetup =
        (elementVars zip nlvs zip args).map{
          case ((elementVar, elementCode), arg) =>
            val elementAtomic = ctx.addReferenceObj("lambdaElement",
              elementVar.asInstanceOf[NamedLambdaVariable].value)

            val atomicAssign = assignAtomic(elementAtomic, elementCode.value,
              elementCode.isNull, elementVar.nullable)
            val boxed = CodeGenerator.boxedType(elementVar.dataType)

            val snippet = s"""
               // gen the arg code LambdaVariable - ${elementVar.name}
               ${arg.code}
               if (!${arg.isNull}) {
                 ${elementCode.value} = ($boxed) ${arg.value};
               }
               ${
                 if (elementVar.nullable)
                   s"""
                    ${elementCode.isNull} = ${arg.isNull};
                   """
                 else ""
               }
               $atomicAssign
            """
            snippet
        }.mkString("")

      val lambdaName = name.getOrElse("<undefined>")

      // CodegenContext seems to expect
      ev.copy(code =
        code"""
         // Lambda FunN - $lambdaName
         // setup the args
         $argSetup
         // gen the function
         ${fun.code}

         // capture the result of the function
         $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         boolean ${ev.isNull} = ${fun.isNull};
         if (!${ev.isNull}) {
            ${ev.value} = ($boxed) ${fun.value};
         }
         // End FunN - $lambdaName
          """)
    })
  }

  override def withFunction(function: Expression): HigherOrderFunction with Binder = copy(function = function)

  override def argsToBind: Seq[Expression] = arguments
}
