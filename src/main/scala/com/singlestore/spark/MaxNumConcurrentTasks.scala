package com.singlestore.spark

import java.lang.reflect.{InvocationTargetException, Method}

import scala.collection.mutable

import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.resource.ResourceProfile

/**
  * Returns the maximum number of tasks that can run concurrently on the cluster.
  *
  * Spark exposes the required members only as `private[spark]` / `private[scheduler]`,
  * so they are called reflectively.
  */
object MaxNumConcurrentTasks {
  private lazy val dagSchedulerMethod: Method =
    classOf[SparkContext].getMethod("dagScheduler")

  private lazy val getShuffleDependenciesAndResourceProfilesMethod: Method =
    dagSchedulerMethod.getReturnType
      .getMethod("getShuffleDependenciesAndResourceProfiles", classOf[RDD[_]])

  private lazy val mergeResourceProfilesForStageMethod: Method =
    dagSchedulerMethod.getReturnType
      .getMethod("mergeResourceProfilesForStage", classOf[mutable.HashSet[_]])

  private lazy val maxNumConcurrentTasksMethod: Method =
    classOf[SparkContext].getMethod("maxNumConcurrentTasks", classOf[ResourceProfile])

  def get(rdd: RDD[_]): Int =
    try {
      val sparkContext = rdd.sparkContext
      val dagScheduler = dagSchedulerMethod.invoke(sparkContext)
      val (_, profiles) = getShuffleDependenciesAndResourceProfilesMethod
        .invoke(dagScheduler, rdd)
        .asInstanceOf[(AnyRef, AnyRef)]
      val resourceProfile = mergeResourceProfilesForStageMethod.invoke(dagScheduler, profiles)
      maxNumConcurrentTasksMethod.invoke(sparkContext, resourceProfile).asInstanceOf[Int]
    } catch {
      case e: InvocationTargetException => throw Option(e.getCause).getOrElse(e)
    }
}
