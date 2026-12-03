package com.singlestore.spark

import java.lang.reflect.{InvocationTargetException, Method}

import org.apache.spark.TaskContext
import org.apache.spark.executor.OutputMetrics

object MetricsHandler {
  // `OutputMetrics.setRecordsWritten` is `private[spark]`,
  // which Scala compiles as a public JVM method.
  // It is called reflectively.
  private lazy val setRecordsWrittenMethod: Method =
    classOf[OutputMetrics].getMethod("setRecordsWritten", classOf[Long])

  def setRecordsWritten(r: Long): Unit = {
    val outputMetrics = TaskContext.get().taskMetrics().outputMetrics
    try {
      setRecordsWrittenMethod.invoke(outputMetrics, Long.box(r))
      ()
    } catch {
      case e: InvocationTargetException if e.getCause != null => throw e.getCause
    }
  }
}
