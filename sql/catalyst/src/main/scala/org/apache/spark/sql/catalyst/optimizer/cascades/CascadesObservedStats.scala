/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.catalyst.optimizer.cascades

import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Statistics}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag

/**
 * Tag and hook that let sql/core feed observed runtime statistics into Catalyst before Cascades
 * costs a plan. The store itself lives in sql/core because it reads AQE stages and scan metadata.
 */
object CascadesObservedStats {

  /**
   * Row count and byte size observed for this logical operator on an earlier query.
   * [[org.apache.spark.sql.catalyst.plans.logical.statsEstimation.LogicalPlanStats]] prefers it
   * over the estimate and keeps the estimated column statistics.
   */
  val TAG: TreeNodeTag[Statistics] = TreeNodeTag[Statistics]("cascadesObservedRuntimeStats")

  @volatile private var applyFn: LogicalPlan => Unit = (_: LogicalPlan) => ()

  /** Installed once by sql/core. Later installs replace the previous function. */
  def install(fn: LogicalPlan => Unit): Unit = {
    applyFn = fn
  }

  /** Tags `plan` in place. No-op until [[install]] has run. */
  def apply(plan: LogicalPlan): Unit = applyFn(plan)
}
