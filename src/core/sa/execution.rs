use petgraph::prelude::NodeIndex;
use petgraph::Incoming;
use serde::Deserialize;
use tracing::{info, warn};

use crate::core::agent_instance::{AgentInstance, AgentRole};
use crate::core::agent_runner::{TaskContext, TaskResult};
use crate::memory::l2_blackboard::QueryFilter;
use crate::CoreError;

use super::agent::SupervisorAgent;
use super::types::*;

/// Keep tool calls from earlier steps on the `TaskResult` the executor sees.
/// A later step replaces `last_result`; without this, its empty tracker would
/// drop built-in calls the invocation usage is supposed to record.
fn carry_tracked_actions(result: &mut TaskResult, prior: &mut Option<TaskResult>) {
    let Some(prior) = prior.as_mut() else {
        return;
    };
    if prior.tracked_actions.is_empty() {
        return;
    }
    let mut actions = std::mem::take(&mut prior.tracked_actions);
    actions.append(&mut result.tracked_actions);
    result.tracked_actions = actions;
}

/// Keep a parallel agent's `Err`, including `llm_not_configured`, on the
/// parent result so PDCA can stop. A dropped join is recorded as a failure
/// instead of disappearing from the group.
fn parallel_join_result(
    task_iri: &str,
    joined: Result<Result<TaskResult, CoreError>, tokio::task::JoinError>,
) -> TaskResult {
    match joined {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => {
            warn!("Parallel agent failed: {}", error);
            TaskResult::failed(
                task_iri,
                error.to_string(),
                crate::gateway::recorded_error_class(&error),
            )
        }
        Err(error) => {
            warn!("Parallel agent panicked: {}", error);
            TaskResult::failed(
                task_iri,
                format!("parallel agent join failed: {error}"),
                "parallel_agent_join_failed",
            )
        }
    }
}

fn collect_tracked_actions(
    prior: &Option<TaskResult>,
    results: &[TaskResult],
) -> Vec<crate::core::tracked_action::TrackedAction> {
    let mut actions = prior
        .as_ref()
        .map(|result| result.tracked_actions.clone())
        .unwrap_or_default();
    for result in results {
        actions.extend(result.tracked_actions.iter().cloned());
    }
    actions
}

impl SupervisorAgent {
    fn create_agent(&self, role: AgentRole, cycle_id: &str) -> AgentInstance {
        let agent_id = format!(
            "{}_{}_{}",
            cycle_id,
            role,
            uuid::Uuid::new_v4().hyphenated()
        );
        AgentInstance::new(agent_id, role)
    }

    async fn dispatch_agent(
        &self,
        role: AgentRole,
        context: TaskContext,
        cycle_id: &str,
        plan_step: Option<PlanStep>,
        timeout_secs: u64,
    ) -> Result<TaskResult, CoreError> {
        let agent = self.create_agent(role, cycle_id);

        // Query context from L2 blackboard (replaces prev_summary)
        // Use query_nodes_filtered for role/cycle-aware context (AA uses prev_summary)
        let sharing_permitted = context.share_prompt_context && context.isolation_claims.is_some();
        let prev_agent_summary = sharing_permitted
            .then(|| context.prev_agent_summary.clone())
            .flatten();
        let prev_summary = if role == AgentRole::Act {
            prev_agent_summary.clone()
        } else if let (Some(blackboard), Some(claims)) =
            (&self.blackboard, context.isolation_claims.as_ref())
        {
            let prev_role = match role {
                AgentRole::Do => Some(AgentRole::Plan),
                AgentRole::Check => Some(AgentRole::Do),
                _ => None,
            };
            // Only apply cycle_id filter when we have a specific role filter
            // (PA sees all context nodes; DA/CA see only the previous agent's output from this cycle)
            let filter = QueryFilter {
                role: prev_role,
                cycle_id: prev_role.map(|_| cycle_id.to_string()),
                node_type: None,
            };
            let nodes = blackboard
                .query_prompt_nodes(
                    &context.task_iri,
                    &filter,
                    crate::memory::l2_blackboard::PromptReadScope {
                        agent_id: &agent.agent_id,
                        claims,
                    },
                )
                .unwrap_or_default();
            if !nodes.is_empty() {
                let mut contents: Vec<String> = Vec::new();
                let mut summaries: Vec<String> = Vec::new();
                for n in nodes.iter() {
                    if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&n.json_ld) {
                        let role = parsed.get("role").and_then(|v| v.as_str()).unwrap_or("");
                        let prefix = if !role.is_empty() {
                            format!("[{}] ", role)
                        } else {
                            String::new()
                        };
                        // Prefer content field (full LLM output)
                        if let Some(content) = parsed.get("content").and_then(|s| s.as_str()) {
                            let trimmed = content.trim();
                            if !trimmed.is_empty() && trimmed.len() > 20 {
                                contents.push(format!("{}{}", prefix, trimmed));
                                continue;
                            }
                        }
                        // Fallback to summary field
                        if let Some(summary) = parsed.get("summary").and_then(|s| s.as_str()) {
                            let trimmed = summary.trim();
                            if !trimmed.is_empty() {
                                summaries.push(format!("{}{}", prefix, trimmed));
                            }
                        }
                    }
                }
                // Prefer content with substance
                if !contents.is_empty() {
                    Some(contents.join("\n\n---\n\n"))
                } else if !summaries.is_empty() {
                    Some(summaries.join("\n"))
                } else {
                    prev_agent_summary.clone()
                }
            } else {
                prev_agent_summary.clone()
            }
        } else {
            prev_agent_summary.clone()
        };

        // Activate the MemoryScheduler context path: when the blackboard
        // yields no role-filtered context, recall via the scheduler instead of
        // silently falling back to prev_agent_summary.
        //
        // Ported from doiito/gliding_horse (MIT), Copyright (c) 2026 doiito.
        let prev_summary = if sharing_permitted && prev_summary.is_none() {
            if let Some(ref sched) = self.scheduler {
                match sched
                    .context_request_with_decay(
                        role,
                        &context.task_iri,
                        0.5,
                        context.isolation_claims.as_ref(),
                    )
                    .await
                {
                    Ok(recalled) if !recalled.trim().is_empty() => Some(recalled),
                    _ => prev_summary,
                }
            } else {
                prev_summary
            }
        } else {
            prev_summary
        };

        let context = if let Some(ref summary) = prev_summary {
            context.with_prev_summary(summary)
        } else {
            context
        };

        self.event_bus.clear_dispatch_timeout(&context.task_iri);
        info!(agent_id = %agent.agent_id, role = ?role, task = %context.task_iri, "Dispatching agent with isolation");

        self.event_bus
            .emit(
                &context.task_iri,
                &format!("{:?}_STARTED", role),
                &agent.agent_id,
                &serde_json::json!({"cycle_id": cycle_id}).to_string(),
            )
            .await;

        // Execute with independent BizAgent instance (agent isolation), with optional per-node timeout
        let iri = context.task_iri.clone();
        let exec_fut = self
            .runner
            .execute_with_biz_agent(&agent, context, plan_step);
        let result = if timeout_secs > 0 {
            let mut exec_fut = Box::pin(exec_fut);
            tokio::select! {
                biased;
                r = &mut exec_fut => r?,
                _ = tokio::time::sleep(std::time::Duration::from_secs(timeout_secs)) => {
                    warn!(role = ?role, timeout = timeout_secs, "Agent dispatch timed out");
                    // Signal inner LLM/tool loops, then give them a short
                    // grace period to unwind before the waiter returns.
                    self.event_bus.mark_dispatch_timeout(&iri);
                    let summary = format!(
                        "Agent {:?} timed out after {} seconds",
                        role, timeout_secs
                    );
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        &mut exec_fut,
                    )
                    .await
                    {
                        Ok(Ok(mut inner)) => {
                            if inner.status != "cancelled" && inner.status != "canceled" {
                                inner.status = "timeout".to_string();
                                inner.verdict =
                                    Some(crate::core::agent_runner::TaskVerdict::Timeout);
                                if inner.summary.trim().is_empty() {
                                    inner.summary = summary;
                                }
                            }
                            inner
                        }
                        Ok(Err(_)) | Err(_) => TaskResult {
                            task_iri: iri,
                            status: "timeout".to_string(),
                            verdict: Some(crate::core::agent_runner::TaskVerdict::Timeout),
                            summary,
                            output: None,
                            jsonld_output: None,
                            artifacts: vec![],
                            errors: vec!["timeout".to_string()],
                            turn_count: 0,
                            tool_call_count: 0,
                            five_w2h_updates: None,
                            tracked_actions: vec![],
                            archive_iri: None,
                        },
                    }
                }
            }
        } else {
            exec_fut.await?
        };

        match result.status.as_str() {
            "success" => {
                let task_result =
                    serde_json::json!({"status": "success", "summary": &result.summary});
                self.perception.on_task_end(&task_result, &result.task_iri);
            }
            "failed" => {
                let task_result =
                    serde_json::json!({"status": "failed", "summary": &result.summary});
                self.perception.on_task_end(&task_result, &result.task_iri);
            }
            _ => {}
        }

        self.event_bus
            .emit(
                &result.task_iri,
                &format!("{:?}_COMPLETED", role),
                &agent.agent_id,
                &serde_json::json!({"status": &result.status, "summary": &result.summary})
                    .to_string(),
            )
            .await;

        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn dispatch_agents_parallel(
        &self,
        role: AgentRole,
        count: usize,
        base_objective: &str,
        task_iri: &str,
        cycle_id: &str,
        max_iterations: u32,
        timeout_secs: u64,
    ) -> Result<Vec<TaskResult>, CoreError> {
        let _ = self
            .event_bus
            .emit(
                task_iri,
                "PARALLEL_START",
                "system:sa",
                &serde_json::json!({
                    "role": format!("{:?}", role),
                    "count": count,
                    "cycle_id": cycle_id,
                })
                .to_string(),
            )
            .await;

        let runner = self.runner.clone();
        let mut handles = Vec::new();

        for i in 0..count {
            let objective = format!("[{}-{}] {}", role, i + 1, base_objective);
            let ctx = TaskContext::new(task_iri, &objective, max_iterations);
            let tid = cycle_id.to_string();
            let runner_clone = runner.clone();

            handles.push(crate::observability::spawn_with_context(async move {
                let agent_id = format!("{}_{}_{}", tid, role, uuid::Uuid::new_v4().hyphenated());
                let mut agent = AgentInstance::new(agent_id, role);
                let iri = ctx.task_iri.clone();
                if timeout_secs > 0 {
                    let mut fut = Box::pin(runner_clone.execute(&mut agent, ctx));
                    tokio::select! {
                        biased;
                        r = &mut fut => r,
                        _ = tokio::time::sleep(std::time::Duration::from_secs(timeout_secs)) => {
                            if let Some(bus) = runner_clone.event_bus.as_ref() {
                                bus.mark_dispatch_timeout(&iri);
                            }
                            let summary = format!(
                                "Parallel agent {:?} timed out after {}s",
                                role, timeout_secs
                            );
                            match tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                &mut fut,
                            )
                            .await
                            {
                                Ok(Ok(mut inner)) => {
                                    if inner.status != "cancelled" && inner.status != "canceled" {
                                        inner.status = "timeout".to_string();
                                        inner.verdict = Some(
                                            crate::core::agent_runner::TaskVerdict::Timeout,
                                        );
                                        if inner.summary.trim().is_empty() {
                                            inner.summary = summary;
                                        }
                                    }
                                    Ok(inner)
                                }
                                Ok(Err(_)) | Err(_) => Ok(TaskResult {
                                    task_iri: iri,
                                    status: "timeout".to_string(),
                                    verdict: Some(
                                        crate::core::agent_runner::TaskVerdict::Timeout,
                                    ),
                                    summary,
                                    output: None,
                                    jsonld_output: None,
                                    artifacts: vec![],
                                    errors: vec!["timeout".to_string()],
                                    turn_count: 0,
                                    tool_call_count: 0,
                                    five_w2h_updates: None,
                                    tracked_actions: vec![],
                                    archive_iri: None,
                                }),
                            }
                        }
                    }
                } else {
                    runner_clone.execute(&mut agent, ctx).await
                }
            }));
        }

        let mut results = Vec::new();
        for joined in join_all_aborting_on_drop(handles).await {
            results.push(parallel_join_result(task_iri, joined));
        }

        let _ = self
            .event_bus
            .emit(
                task_iri,
                "PARALLEL_COMPLETE",
                "system:sa",
                &serde_json::json!({
                    "role": format!("{:?}", role),
                    "success_count": results.len(),
                    "total_count": count,
                })
                .to_string(),
            )
            .await;

        info!(count = results.len(), "Parallel agents completed");
        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_plan(
        &mut self,
        plan: ExecutionPlan,
        task_iri: &str,
        user_input: &str,
        five_w2h: crate::core::five_w2h::Task5W2H,
        five_w2h_iri: &str,
        resumed_messages: Option<Vec<crate::gateway::unified_gateway::ChatMessage>>,
        initial_prev_summary: Option<String>,
        resumed_pdca_steps: Vec<PdcaStepKind>,
    ) -> Result<TaskResult, CoreError> {
        let started = std::time::Instant::now();
        let plan_name = plan.plan_id.clone();
        let result = self
            .execute_plan_inner(
                plan,
                task_iri,
                user_input,
                five_w2h,
                five_w2h_iri,
                resumed_messages,
                initial_prev_summary,
                resumed_pdca_steps,
            )
            .await;
        let latency_ms = started.elapsed().as_millis() as u64;
        let (outcome, error_class) = match &result {
            Ok(task) if task.status == "cancelled" => ("cancelled", Some("cancelled")),
            Ok(task) if task.status == "failed" => ("error", Some("plan_failed")),
            Ok(_) => ("ok", None),
            Err(_) => ("error", Some("plan_error")),
        };
        crate::observability::spans::record_plan_step(&plan_name, latency_ms, outcome, error_class);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_plan_inner(
        &mut self,
        plan: ExecutionPlan,
        task_iri: &str,
        user_input: &str,
        mut five_w2h: crate::core::five_w2h::Task5W2H,
        five_w2h_iri: &str,
        resumed_messages: Option<Vec<crate::gateway::unified_gateway::ChatMessage>>,
        initial_prev_summary: Option<String>,
        resumed_pdca_steps: Vec<PdcaStepKind>,
    ) -> Result<TaskResult, CoreError> {
        let cycle_id = self
            .active_cycles
            .iter()
            .find(|(_, c)| c.task_iri == task_iri)
            .map(|(id, _)| id.clone())
            .unwrap_or_else(|| format!("cycle_{}", uuid::Uuid::new_v4().hyphenated()));

        let _task_id = task_iri
            .strip_prefix("iri://task/")
            .unwrap_or_else(|| task_iri.strip_prefix("iri://").unwrap_or(task_iri));

        if let Some(cycle) = self.active_cycles.get_mut(&cycle_id) {
            cycle.phase = CyclePhase::Dispatching;
            cycle.phase_history.push("Dispatching".to_string());
        }

        info!(plan_id = %plan.plan_id, steps = plan.steps.len(), "Executing plan with detailed steps");

        if let Some(prefetch) = &self.prefetch_engine {
            let entities: Vec<String> = plan
                .steps
                .iter()
                .filter_map(|s| {
                    if s.expected_output.starts_with("iri://") {
                        Some(s.expected_output.clone())
                    } else {
                        None
                    }
                })
                .collect();
            prefetch
                .on_intent_change(&plan.description, &entities)
                .await;
        }

        let mut last_result: Option<TaskResult> = None;
        let mut prev_summary: Option<String> = initial_prev_summary;
        // Track the Do agent's output separately so AA can access it alongside CA's evaluation.
        let mut da_output: Option<String> = None;

        // Resume mode: determine which phase to start from
        // Load latest checkpoint from L0 to resolve phase tags
        let resume_skip_phases: Vec<AgentRole> = if !resumed_pdca_steps.is_empty() {
            resumed_pdca_steps
                .iter()
                .map(|step| match step {
                    PdcaStepKind::Plan => AgentRole::Plan,
                    PdcaStepKind::Do => AgentRole::Do,
                    PdcaStepKind::Check => AgentRole::Check,
                    PdcaStepKind::Act => AgentRole::Act,
                })
                .collect()
        } else if resumed_messages.is_some() {
            let cm = crate::core::checkpoint::CheckpointManager::with_persistence(
                self.runner.l0_store.clone(),
            );
            let skip_roles = match cm.restore_latest_with_skip_roles(task_iri)? {
                Some((_, roles)) => roles,
                None => vec!["Plan".to_string()],
            };
            skip_roles
                .iter()
                .filter_map(|r| match r.as_str() {
                    "Plan" => Some(AgentRole::Plan),
                    "Do" => Some(AgentRole::Do),
                    "Check" => Some(AgentRole::Check),
                    "Act" => Some(AgentRole::Act),
                    _ => None,
                })
                .collect()
        } else {
            vec![]
        };
        info!("[resume] skip phases: {:?}", resume_skip_phases);

        // Resume mode: prefer restoring from checkpoint's prev_summary field
        // If no prev_summary in checkpoint, extract PA output from history messages
        let resume_prev_summary: Option<String> = if resumed_messages.is_some() {
            // Try to read saved prev_summary from L0 checkpoint
            let cm = crate::core::checkpoint::CheckpointManager::with_persistence(
                self.runner.l0_store.clone(),
            );
            let from_cp: Option<String> =
                cm.restore_latest(task_iri)?.and_then(|cp| cp.prev_summary);
            if from_cp.is_some() {
                from_cp
            } else {
                // Fallback: extract PA phase output from history messages as prev_summary
                resumed_messages.as_ref().and_then(|msgs| {
                    let mut found_first_user = false;
                    for msg in msgs.iter() {
                        if msg.role == "user" && !found_first_user {
                            found_first_user = true;
                            continue;
                        }
                        if msg.role == "assistant" && found_first_user {
                            return Some(msg.content.as_text());
                        }
                    }
                    msgs.iter()
                        .rev()
                        .find(|m| m.role == "assistant")
                        .map(|m| m.content.as_text())
                })
            }
        } else {
            None
        };

        let _task_level = match plan.task_complexity {
            TaskComplexity::Instant => "Instant",
            TaskComplexity::Simple => "Simple",
            TaskComplexity::Standard => "Standard",
            TaskComplexity::Complex => "Complex",
            TaskComplexity::Exploratory => "Complex",
            TaskComplexity::Emergency => "Standard",
            TaskComplexity::Recursive => "Recursive",
        };

        // --- Unified DAG execution path ---
        // Convert ExecutionPlan to DAG (LLM path adapter) or use external JSON-LD DAG directly (--workflow path)
        let dag = if let Some(ref dag_jsonld) = plan.dag_jsonld {
            let def =
                crate::core::workflow::loader::load_workflow_jsonld(dag_jsonld).map_err(|e| {
                    CoreError::Internal {
                        message: format!("Workflow parsing failed: {}", e),
                    }
                })?;
            crate::core::workflow::loader::build_dag(&def).map_err(|e| CoreError::Internal {
                message: format!("DAG build failed: {}", e),
            })?
        } else {
            let wf = crate::core::workflow::adapter::plan_to_workflow(&plan, task_iri);
            crate::core::workflow::loader::build_dag(&wf).map_err(|e| CoreError::Internal {
                message: format!("DAG build failed: {}", e),
            })?
        };
        let order = crate::core::workflow::loader::topological_order(&dag).map_err(|e| {
            CoreError::Internal {
                message: format!("Topological sort failed: {}", e),
            }
        })?;

        let mut completed_node_results: std::collections::HashMap<
            String,
            crate::core::workflow::NodeResult,
        > = std::collections::HashMap::new();
        let mut skip_nodes: std::collections::HashSet<String> = std::collections::HashSet::new();

        // ── Compute topological depth for wave-based parallel dispatch ──
        // Depth = longest path from entry node (all predecessors must complete before this depth)
        let mut node_depth: std::collections::HashMap<NodeIndex, usize> =
            std::collections::HashMap::new();
        for &nidx in &order {
            let depth = dag
                .graph
                .neighbors_directed(nidx, Incoming)
                .filter_map(|p| node_depth.get(&p))
                .max()
                .map(|d| d + 1)
                .unwrap_or(0);
            node_depth.insert(nidx, depth);
        }
        // Group consecutive order indices with the same depth into waves
        let mut waves: Vec<Vec<usize>> = Vec::new();
        {
            let mut pos = 0;
            while pos < order.len() {
                let d = node_depth[&order[pos]];
                let mut wave = vec![pos];
                pos += 1;
                while pos < order.len() && node_depth[&order[pos]] == d {
                    wave.push(pos);
                    pos += 1;
                }
                waves.push(wave);
            }
        }

        // Execute DAG wave by wave — nodes at the same topological depth have all deps met
        // and can run concurrently via join_all
        for wave in &waves {
            // Cancel and completion are terminal. Do not dispatch another
            // wave, tool call, or sub-task after the record is closed.
            // The check is per wave so a cancel that arrives while the
            // previous wave is awaiting agents is observed before the next
            // dispatch, not only at the start of the plan.
            if self.task_stop_requested(task_iri) {
                return Ok(TaskResult::cancelled(task_iri));
            }
            // ═══════════════════════════════════════════════════════════
            // Phase 1: Pre-process each node in the wave
            // (skip checks, HumanApprovalNode, objective building, context)
            // ═══════════════════════════════════════════════════════════
            struct WaveTask {
                wi: usize,
                ni: NodeIndex,
                step: PlanStep,
                ctx: TaskContext,
                timeout_secs: u64,
            }
            let mut agent_tasks: Vec<WaveTask> = Vec::new();

            for &wi in wave {
                let ni = order[wi];
                let nd = &dag.graph[ni].def;
                let step = crate::core::workflow::adapter::node_to_planstep(nd);

                // Check skip set (branch jump from HumanApprovalNode)
                if skip_nodes.contains(&nd.id) {
                    info!(node_id = %nd.id, "HumanApprovalNode branch jump: skipping this node");
                    continue;
                }

                // Resume mode: skip completed phases
                if resume_skip_phases.contains(&step.role) {
                    info!(role = ?step.role, "[resume] skipping completed phase");
                    if prev_summary.is_none() {
                        prev_summary = resume_prev_summary.clone().or_else(|| {
                            Some("Restored from checkpoint, preceding phase completed.".to_string())
                        });
                    }
                    continue;
                }

                // HumanApprovalNode: blocking, runs inline in the wave's pre-phase
                if nd.node_type == "HumanApprovalNode" {
                    let approval = self
                        .request_human_approval_general(&nd.approval_prompt, &nd.id, task_iri)
                        .await?;

                    let status = if approval.approved {
                        "approved"
                    } else {
                        "rejected"
                    };
                    let summary = format!(
                        "[HumanApproval] {}: {}",
                        if approval.approved {
                            "Approved"
                        } else {
                            "Rejected"
                        },
                        approval.comment.as_deref().unwrap_or("")
                    );

                    completed_node_results.insert(
                        nd.id.clone(),
                        crate::core::workflow::NodeResult {
                            node_id: nd.id.clone(),
                            status: status.to_string(),
                            summary: summary.clone(),
                            archive_iri: None,
                            turn_count: 0,
                            tool_call_count: 0,
                            error: if approval.approved {
                                None
                            } else {
                                Some("User rejected".to_string())
                            },
                            output: None,
                            artifacts: vec![],
                        },
                    );

                    let mut ha_result = TaskResult {
                        task_iri: task_iri.to_string(),
                        status: status.to_string(),
                        verdict: None,
                        summary: summary.clone(),
                        output: None,
                        jsonld_output: None,
                        artifacts: vec![],
                        errors: vec![],
                        turn_count: 0,
                        tool_call_count: 0,
                        five_w2h_updates: None,
                        tracked_actions: vec![],
                        archive_iri: None,
                    };
                    prev_summary = Some(format!("## Human Approval Result\n{}", summary));
                    carry_tracked_actions(&mut ha_result, &mut last_result);
                    last_result = Some(ha_result);

                    // Branch jump handling (rejected → skip to reject target)
                    if !approval.approved {
                        if let Some(ref reject_target) = nd.approval_next_on_reject {
                            let mut found = false;
                            for &skip_nidx in order.iter().skip(wi + 1) {
                                let sid = dag.graph[skip_nidx].def.id.clone();
                                if sid == *reject_target {
                                    found = true;
                                    break;
                                }
                                skip_nodes.insert(sid);
                            }
                            if !found {
                                for &skip_nidx in order.iter().skip(wi + 1) {
                                    skip_nodes.insert(dag.graph[skip_nidx].def.id.clone());
                                }
                            }
                        }
                    }
                    // Approved → skip to approve target
                    if approval.approved {
                        if let Some(ref approve_target) = nd.approval_next_on_approve {
                            let mut found = false;
                            for &skip_nidx in order.iter().skip(wi + 1) {
                                let sid = dag.graph[skip_nidx].def.id.clone();
                                if sid == *approve_target {
                                    found = true;
                                    break;
                                }
                                skip_nodes.insert(sid);
                            }
                            if !found {
                                for &skip_nidx in order.iter().skip(wi + 1) {
                                    skip_nodes.insert(dag.graph[skip_nidx].def.id.clone());
                                }
                            }
                        }
                    }

                    info!(node_id = %nd.id, status = %status, "HumanApprovalNode processing complete");
                    continue;
                }

                // ── Supplementary input processing & pause check ──
                self.check_and_process_supplementary_inputs(task_iri, &step.role, &step.objective)
                    .await?;
                // Cycle timeout check
                {
                    let cycle_start = self.active_cycles.get(&cycle_id).map(|c| c.started_at);
                    if let Some(started_at) = cycle_start {
                        let elapsed = jiff::Timestamp::now().duration_since(started_at);
                        if elapsed.as_secs() > self.perception.cycle_timeout_secs() {
                            let intervention = self.perception.on_cycle_timeout(
                                &cycle_id,
                                task_iri,
                                elapsed.as_secs() as f64,
                            );
                            if intervention.should_interrupt {
                                let _ = tokio::time::timeout(
                                    std::time::Duration::from_secs(self.execution_timeout_secs),
                                    self.execute_intervention(intervention, task_iri),
                                )
                                .await;
                            }
                        }
                    }
                }
                // Pause check
                let paused = self
                    .active_cycles
                    .get(&cycle_id)
                    .map(|c| c.phase == CyclePhase::Idle)
                    .unwrap_or(false);
                if paused {
                    info!(step_id = %step.step_id, role = ?step.role, "Execution paused, waiting for resume");
                    loop {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        let mut payloads = Vec::new();
                        if let Some(ref mut receiver) = self.event_receiver {
                            while let Ok(event) = receiver.try_recv() {
                                if event.task_iri != task_iri {
                                    continue;
                                }
                                if event.event_type == "USER_SUPPLEMENTARY_INPUT" {
                                    payloads.push(event.payload.clone());
                                }
                            }
                        }
                        for payload in payloads {
                            self.enqueue_supplementary_input(task_iri, &payload);
                        }
                        let resumed = self
                            .active_cycles
                            .get(&cycle_id)
                            .map(|c| c.phase == CyclePhase::Executing)
                            .unwrap_or(false);
                        if resumed {
                            break;
                        }
                    }
                }

                // ── Check for parallel_groups (ExecutionPlan same-role parallelism) ──
                if plan
                    .parallel_groups
                    .iter()
                    .any(|g| g.len() > 1 && g.contains(&step.role))
                {
                    let matching_groups: Vec<_> = plan
                        .parallel_groups
                        .iter()
                        .filter(|g| g.contains(&step.role))
                        .collect();
                    let parallel_group = match matching_groups.first() {
                        Some(g) => (*g).clone(),
                        None => {
                            warn!(role = ?step.role, "No parallel group found despite any() check");
                            continue;
                        }
                    };
                    let count = parallel_group.len();
                    let results = self
                        .dispatch_agents_parallel(
                            step.role,
                            count,
                            &step.objective,
                            task_iri,
                            &cycle_id,
                            self.max_iterations,
                            nd.timeout_secs,
                        )
                        .await?;

                    if results.iter().any(|r| r.status == "failed") {
                        warn!(role = ?step.role, step_id = %step.step_id, "Parallel agent failed");
                        let tracked_actions = collect_tracked_actions(&last_result, &results);
                        return Ok(TaskResult {
                            task_iri: task_iri.to_string(),
                            status: "partial_failure".to_string(),
                            verdict: None,
                            summary: format!("Some parallel {:?} agents failed", step.role),
                            output: None,
                            jsonld_output: None,
                            artifacts: Vec::new(),
                            errors: crate::gateway::propagate_child_error_classes(&results),
                            turn_count: results.iter().map(|r| r.turn_count).sum(),
                            tool_call_count: results.iter().map(|r| r.tool_call_count).sum(),
                            five_w2h_updates: None,
                            tracked_actions,
                            archive_iri: None,
                        });
                    }

                    let combined_summary: String = results
                        .iter()
                        .map(|r| {
                            let iri_part = r
                                .archive_iri
                                .as_ref()
                                .map(|iri| format!(" | read_agent_output query: {}", iri))
                                .unwrap_or_default();
                            format!("[{}] {}{}", r.task_iri, r.summary, iri_part)
                        })
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    prev_summary = Some(combined_summary);
                    let tracked_actions = collect_tracked_actions(&last_result, &results);
                    if let Some(mut result) = results.into_iter().last() {
                        result.tracked_actions = tracked_actions;
                        last_result = Some(result);
                    } else if let Some(prior) = last_result.as_mut() {
                        prior.tracked_actions = tracked_actions;
                    }
                    continue;
                }

                // ── Build objective (PDCA role-specific templates) ──
                let cycle_hints = self
                    .active_cycles
                    .values()
                    .find(|c| c.task_iri == task_iri)
                    .map(|c| c.experience_hints.clone())
                    .unwrap_or_default();
                let hints_block = if cycle_hints.is_empty() {
                    String::new()
                } else {
                    format!(
                        "\n\n## Historical Experience\n{}",
                        cycle_hints
                            .iter()
                            .map(|h| format!("- {}", h))
                            .collect::<Vec<_>>()
                            .join("\n")
                    )
                };
                let objective = match (&prev_summary, step.role) {
                    (Some(summary), AgentRole::Plan) => {
                        format!("{}\n\n## User Task\n{}{}\n\n## Feedback from Previous PDCA Cycle\n{}\n\nPlease create a detailed execution plan for the above user task, addressing all feedback from the previous cycle.", step.objective, user_input, hints_block, summary)
                    }
                    (Some(summary), AgentRole::Do) => {
                        format!("{}\n\nUpper PA's Plan:\n{}{}\n\nPlease execute the task according to the plan.", step.objective, summary, hints_block)
                    }
                    (Some(summary), AgentRole::Check) => {
                        format!("{}\n\nExecution Results:\n{}{}\n\nPlease verify whether the execution results are correct and complete.", step.objective, summary, hints_block)
                    }
                    (Some(summary), AgentRole::Act) => {
                        let da_context = da_output
                            .as_ref()
                            .filter(|_| da_output.as_ref().is_some_and(|da| da != summary))
                            .map(|da| format!("\n\n## Execution Results\n{}", da))
                            .unwrap_or_default();
                        format!("{}\n\n## Original Task\n{}{}\n\n## Check Conclusions\n{}{}\n\nPlease make final decisions and summarize.", step.objective, user_input, da_context, summary, hints_block)
                    }
                    (None, AgentRole::Plan) => {
                        format!("{}\n\n## User Task\n{}{}\n\nPlease create a detailed execution plan for the above user task.", step.objective, user_input, hints_block)
                    }
                    _ => step.objective.clone(),
                };

                // ── Build context ──
                let mut context = TaskContext::new(task_iri, &objective, self.max_iterations)
                    .with_original_task(user_input)
                    .with_step_info(&step.expected_output, &step.success_criteria)
                    .with_cycle_id(&cycle_id);
                if let Some(claims) = self.isolation_claims.clone() {
                    context = context.with_isolation_claims(claims);
                }
                context = context.with_five_w2h(five_w2h_iri, five_w2h.clone());

                // Resume mode: history messages on first executed step
                let is_first_executed_step = if resume_skip_phases.is_empty() {
                    wi == 0
                } else {
                    !resume_skip_phases.contains(&step.role)
                        && plan.steps[..wi]
                            .iter()
                            .all(|s| resume_skip_phases.contains(&s.role))
                };
                if is_first_executed_step {
                    if let Some(ref msgs) = resumed_messages {
                        let turn_count =
                            msgs.iter().filter(|m| m.role == "assistant").count() as u32;
                        let tool_count = msgs
                            .iter()
                            .filter(|m| m.role == "tool" || m.tool_call_id.is_some())
                            .count() as u32;
                        context =
                            context.with_resumed_messages(msgs.clone(), turn_count, tool_count);
                    }
                }
                if let Some(ref pv) = prev_summary {
                    context = context.with_prev_summary(pv);
                }

                // ── Thought emission ──
                let role_name = format!("{:?}", step.role);
                self.emit_sa_thought(
                    task_iri,
                    &format!(
                        "Wave step {}/{}: dispatching {} — {}",
                        wi + 1,
                        plan.steps.len(),
                        role_name,
                        step.objective
                    ),
                    &format!("dispatch_{}", role_name.to_lowercase()),
                )
                .await;

                agent_tasks.push(WaveTask {
                    wi,
                    ni,
                    step,
                    ctx: context,
                    timeout_secs: nd.timeout_secs,
                });
            }

            // ═══════════════════════════════════════════════════════════
            // Phase 2: Dispatch all agent nodes in this wave
            // ═══════════════════════════════════════════════════════════
            let num_tasks = agent_tasks.len();

            if num_tasks > 1 {
                // Multi-node wave: concurrent dispatch (all futures share the same type)
                let self_ref: &Self = &*self;
                let mut futs = Vec::new();
                for wt in &agent_tasks {
                    let role = wt.step.role;
                    let ctx = wt.ctx.clone();
                    let step = wt.step.clone();
                    let cid = cycle_id.to_string();
                    let wi = wt.wi;
                    let to = wt.timeout_secs;
                    futs.push(async move {
                        let started = std::time::Instant::now();
                        let result = self_ref
                            .dispatch_agent(role, ctx, &cid, Some(step), to)
                            .await;
                        (wi, started.elapsed().as_millis() as u64, result)
                    });
                }

                let dispatch_results = futures::future::join_all(futs).await;

                for (result_wi, latency_ms, result_res) in dispatch_results {
                    let task_ni = order[result_wi];
                    let task_nd = &dag.graph[task_ni].def;
                    let task_step = crate::core::workflow::adapter::node_to_planstep(task_nd);
                    let result = match result_res {
                        Ok(r) => r,
                        Err(e) => {
                            warn!(error = %e, "Wave node dispatch error");
                            return Ok(TaskResult {
                                task_iri: task_iri.to_string(),
                                status: "failed".to_string(),
                                verdict: None,
                                summary: format!("Wave node dispatch failed: {}", e),
                                output: None,
                                jsonld_output: None,
                                artifacts: vec![],
                                errors: vec![crate::gateway::recorded_error_class(&e)],
                                turn_count: 0,
                                tool_call_count: 0,
                                five_w2h_updates: None,
                                tracked_actions: collect_tracked_actions(&last_result, &[]),
                                archive_iri: None,
                            });
                        }
                    };
                    if let Some(failed_task) = self
                        .handle_step_result(
                            result,
                            task_step,
                            task_ni,
                            result_wi,
                            latency_ms,
                            &mut prev_summary,
                            &mut da_output,
                            &mut last_result,
                            &mut completed_node_results,
                            &mut skip_nodes,
                            &mut five_w2h,
                            task_iri,
                            &cycle_id,
                            &plan,
                            &dag,
                            &order,
                            five_w2h_iri,
                        )
                        .await?
                    {
                        return Ok(failed_task);
                    }
                }
            } else if num_tasks == 1 {
                let wt = agent_tasks.into_iter().next().unwrap();
                let started = std::time::Instant::now();
                let result = self
                    .dispatch_agent(
                        wt.step.role,
                        wt.ctx,
                        &cycle_id,
                        Some(wt.step.clone()),
                        wt.timeout_secs,
                    )
                    .await?;
                let latency_ms = started.elapsed().as_millis() as u64;
                if let Some(failed_task) = self
                    .handle_step_result(
                        result,
                        wt.step,
                        wt.ni,
                        wt.wi,
                        latency_ms,
                        &mut prev_summary,
                        &mut da_output,
                        &mut last_result,
                        &mut completed_node_results,
                        &mut skip_nodes,
                        &mut five_w2h,
                        task_iri,
                        &cycle_id,
                        &plan,
                        &dag,
                        &order,
                        five_w2h_iri,
                    )
                    .await?
                {
                    return Ok(failed_task);
                }
            }
        }

        if let Some(cycle) = self.active_cycles.get_mut(&cycle_id) {
            cycle.phase = CyclePhase::Completed;
            cycle.task_completed = true;
            cycle.phase_history.push("Completed".to_string());
        }

        self.event_bus
            .emit(
                task_iri,
                "CYCLE_COMPLETED",
                "SA",
                &serde_json::json!({"cycle_id": &cycle_id}).to_string(),
            )
            .await;

        Ok(last_result.unwrap_or(TaskResult {
            task_iri: task_iri.to_string(),
            status: "completed".to_string(),
            verdict: None,
            summary: "No agents executed".to_string(),
            output: None,
            jsonld_output: None,
            artifacts: Vec::new(),
            errors: Vec::new(),
            turn_count: 0,
            tool_call_count: 0,
            five_w2h_updates: None,
            tracked_actions: Vec::new(),
            archive_iri: None,
        }))
    }

    /// Process a single DAG node's execution result — handles failure, 5W2H, perception,
    /// AA early exit, recursive sub-cycles, prev_summary tracking, and checkpoint.
    /// Returns `Ok(Some(TaskResult))` if the caller should terminate (node failure),
    /// `Ok(None)` to continue normally.
    #[allow(clippy::too_many_arguments)]
    async fn handle_step_result(
        &self,
        mut result: TaskResult,
        step: PlanStep,
        _node_idx: NodeIndex,
        i: usize,
        latency_ms: u64,
        prev_summary: &mut Option<String>,
        da_output: &mut Option<String>,
        last_result: &mut Option<TaskResult>,
        completed_node_results: &mut std::collections::HashMap<
            String,
            crate::core::workflow::NodeResult,
        >,
        skip_nodes: &mut std::collections::HashSet<String>,
        five_w2h: &mut crate::core::five_w2h::Task5W2H,
        task_iri: &str,
        cycle_id: &str,
        plan: &ExecutionPlan,
        dag: &crate::core::workflow::loader::WorkflowDag,
        order: &[NodeIndex],
        five_w2h_iri: &str,
    ) -> Result<Option<TaskResult>, CoreError> {
        // A cancelled step is terminal. Skip the failure write, the 5W2H
        // update, and any recursive sub-cycle that would follow.
        if result.status == "cancelled" || self.task_stop_requested(task_iri) {
            crate::observability::spans::record_plan_step(
                &format!("{:?}:{}", step.role, step.step_id),
                latency_ms,
                "cancelled",
                Some("cancelled"),
            );
            return Ok(Some(TaskResult::cancelled(task_iri)));
        }
        let step_outcome = if result.status == "failed" {
            ("error", Some("step_failed"))
        } else {
            ("ok", None)
        };
        crate::observability::spans::record_plan_step(
            &format!("{:?}:{}", step.role, step.step_id),
            latency_ms,
            step_outcome.0,
            step_outcome.1,
        );
        let task_id = task_iri
            .strip_prefix("iri://task/")
            .unwrap_or_else(|| task_iri.strip_prefix("iri://").unwrap_or(task_iri));

        // Early return on agent failure
        if result.status == "failed" {
            warn!(role = ?step.role, step_id = %step.step_id, "Agent failed, aborting plan");
            let error_detail = result
                .errors
                .first()
                .map(|e| format!("\n\n**Error details**: {}", e))
                .unwrap_or_default();
            let tracked_actions =
                collect_tracked_actions(last_result, std::slice::from_ref(&result));
            return Ok(Some(TaskResult {
                task_iri: task_iri.to_string(),
                status: "failed".to_string(),
                verdict: None,
                summary: format!(
                    "Agent {:?} failed at step {}{}",
                    step.role, step.step_id, error_detail
                ),
                output: None,
                jsonld_output: None,
                artifacts: Vec::new(),
                errors: result.errors,
                turn_count: result.turn_count,
                tool_call_count: result.tool_call_count,
                five_w2h_updates: None,
                tracked_actions,
                archive_iri: None,
            }));
        }

        // Propagate 5W2H updates
        if let Some(ref updates) = result.five_w2h_updates {
            five_w2h.merge_updates(updates);
            if let Ok(updated_json_ld) = five_w2h.to_json_ld(task_iri) {
                let _ = self
                    .runner
                    .l0_store
                    .store(five_w2h_iri, &updated_json_ld.to_string());
                let cfg = crate::CoreConfig::default();
                if let Some(ref bb) = self.blackboard {
                    if bb
                        .write_node(five_w2h_iri, &updated_json_ld.to_string(), &cfg)
                        .is_ok()
                    {
                        tracing::debug!(five_w2h_iri = %five_w2h_iri, "5W2H update synced to blackboard");
                    }
                }
            }
        }

        // AA freeze
        if step.role == AgentRole::Act && result.status == "success" {
            let is_last_aa = plan
                .steps
                .iter()
                .rposition(|s| s.role == AgentRole::Act)
                .map(|last_act| {
                    plan.steps
                        .iter()
                        .position(|s| s.step_id == step.step_id)
                        .map(|idx| idx >= last_act)
                        .unwrap_or(true)
                })
                .unwrap_or(true);
            if is_last_aa {
                five_w2h.freeze();
                if let Ok(frozen_json_ld) = five_w2h.to_json_ld(task_iri) {
                    let snapshot_iri = format!("iri://task/{}/snapshot", task_id);
                    let _ = self
                        .runner
                        .l0_store
                        .store(&snapshot_iri, &frozen_json_ld.to_string());
                    let _ = self
                        .runner
                        .l0_store
                        .store(five_w2h_iri, &frozen_json_ld.to_string());
                    let cfg = crate::CoreConfig::default();
                    if let Some(ref bb) = self.blackboard {
                        let _ = bb.write_node(&snapshot_iri, &frozen_json_ld.to_string(), &cfg);
                        let _ = bb.write_node(five_w2h_iri, &frozen_json_ld.to_string(), &cfg);
                    }
                    info!(task_iri = %task_iri, "5W2H frozen and archived");
                }
            } else {
                info!(task_iri = %task_iri, step_id = %step.step_id, "Intermediate AA step: 5W2H not frozen yet");
            }
        }

        // Sharing
        self.sharing.create_share(
            &format!("iri://agent/{}", step.role),
            "iri://agent/next",
            &[format!("iri://task/{}/result", task_iri)],
            crate::tools::sharing::ShareType::Projection,
            crate::tools::sharing::Permission::Read,
            Some(3600),
            None,
        );

        // PA perception
        if step.role == AgentRole::Plan && result.status == "success" {
            let plan_data = serde_json::json!({
                "summary": &result.summary,
                "objective": &step.objective,
            });
            let advisories = self.perception.on_plan_completed(&plan_data, task_iri);
            if !advisories.is_empty() {
                info!(
                    count = advisories.len(),
                    "PA perception advisories generated"
                );
            }
        }

        // CA perception
        if step.role == AgentRole::Check && result.status == "success" {
            let check_data = serde_json::json!({
                "summary": &result.summary,
                "objective": &step.objective,
            });
            if let Some(advisory) = self.perception.on_check_completed(&check_data, task_iri) {
                info!(advisory = ?advisory, "CA perception advisories generated");
            }
        }

        // AA early exit — skip remaining PDCA cycles after AA evaluates
        if step.role == AgentRole::Act {
            let has_remaining = (i + 1) < order.len();
            if has_remaining {
                let reason = match result.status.as_str() {
                    "success" => "AA passed, task completed",
                    "failed" | "partial_success" => "AA did not pass",
                    _ => "AA evaluated",
                };
                info!(step_id = %step.step_id, status = %result.status, "{}, skipping remaining PDCA cycles", reason);
                for &skip_nidx in order.iter().skip(i + 1) {
                    skip_nodes.insert(dag.graph[skip_nidx].def.id.clone());
                }
            }
        }

        // Recursive sub-cycle for Do agents
        if step.role == AgentRole::Do
            && (result.status == "success" || result.status == "partial_success")
            && plan.max_recursion_depth > 0
            && (plan.task_complexity == crate::core::sa::types::TaskComplexity::Recursive
                || plan.task_complexity == crate::core::sa::types::TaskComplexity::Complex)
        {
            if self.task_stop_requested(task_iri) {
                return Ok(Some(TaskResult::cancelled(task_iri)));
            }
            let sub_results = self
                .execute_recursive_sub_cycle(
                    &result.summary,
                    task_iri,
                    cycle_id,
                    &step.step_id,
                    plan.max_recursion_depth,
                    1,
                    five_w2h,
                    five_w2h_iri,
                )
                .await;

            match sub_results {
                Ok(sub_summary) => {
                    *prev_summary = Some(format!(
                        "{}\n\n## Sub-task Execution Results\n{}",
                        result.summary, sub_summary
                    ));
                }
                Err(e) => {
                    warn!(error = %e, "Recursive sub-cycle execution failed, using DA original result");
                    *prev_summary = Some(match result.archive_iri {
                        Some(ref iri) => format!(
                            "{}\n\nFor the full report, use read_agent_output tool to query: {}",
                            result.summary, iri
                        ),
                        None => result.summary.clone(),
                    });
                }
            }
        } else {
            *prev_summary = Some(match result.archive_iri {
                Some(ref iri) => format!(
                    "{}\n\nFor the full report, use read_agent_output tool to query: {}",
                    result.summary, iri
                ),
                None => result.summary.clone(),
            });
        }

        carry_tracked_actions(&mut result, last_result);
        *last_result = Some(result);

        // Track Do agent output separately
        if step.role == AgentRole::Do {
            if let Some(ref s) = *prev_summary {
                *da_output = Some(s.clone());
            }
        }

        // 5W2H constraint check
        if let Some(alert) = self.perception.check_5w2h_constraints(five_w2h_iri) {
            tracing::warn!(alert = %alert, "5W2H constraint alert");
            self.event_bus
                .emit(
                    task_iri,
                    &alert,
                    "SA",
                    &serde_json::json!({"task_iri": task_iri}).to_string(),
                )
                .await;
        }

        info!(step_id = %step.step_id, role = ?step.role, status = ?last_result.as_ref().map(|r| &r.status), "Step completed");

        // ── Checkpoint ──
        {
            let cm = crate::core::checkpoint::CheckpointManager::with_persistence(
                self.runner.l0_store.clone(),
            );
            let role_name = format!("{:?}", step.role);
            let state_json = serde_json::json!({
                "turn": last_result.as_ref().map(|r| r.turn_count).unwrap_or(0),
                "tc": last_result.as_ref().map(|r| r.tool_call_count).unwrap_or(0),
                "prompt_tokens": self.runner.total_prompt_tokens.load(std::sync::atomic::Ordering::Relaxed),
                "completion_tokens": self.runner.total_completion_tokens.load(std::sync::atomic::Ordering::Relaxed),
            }).to_string();

            let cycle_state = self.active_cycles.get(cycle_id).map(|c| {
                serde_json::json!({
                    "phase": format!("{:?}", c.phase),
                    "iteration": c.iteration,
                    "phase_history": c.phase_history,
                    "task_completed": c.task_completed,
                    "experience_hints": c.experience_hints,
                })
                .to_string()
            });

            let completed_nodes = if completed_node_results.is_empty() {
                None
            } else {
                Some(serde_json::to_string(completed_node_results).unwrap_or_default())
            };

            let pending_approvals = {
                let map = self.pending_approvals.lock().await;
                if map.is_empty() {
                    None
                } else {
                    Some(serde_json::to_string(&*map).unwrap_or_default())
                }
            };

            let supplement_data = {
                let pending = self.supplement_store.take_pending(task_iri);
                if pending.is_empty() {
                    None
                } else {
                    let entries: Vec<serde_json::Value> = pending
                        .iter()
                        .map(|e| {
                            serde_json::json!({
                                "content": e.content,
                                "relevance_score": e.relevance_score,
                                "timestamp": e.timestamp,
                            })
                        })
                        .collect();
                    Some(serde_json::to_string(&entries).unwrap_or_default())
                }
            };

            let cp_name = format!("step_complete_{}", role_name);
            let tags = vec![role_name.clone(), "step_complete".to_string()];

            if last_result
                .as_ref()
                .is_some_and(|result| result.status == "success")
            {
                if let Err(e) = cm.write_pdca_envelope(
                    task_iri,
                    PdcaStepKind::from(step.role),
                    self.isolation_claims.as_ref(),
                    // Per-turn schema capture lands in #38. Plan metadata is not
                    // evidence that a schema was advertised to this model turn.
                    &[],
                ) {
                    warn!("[checkpoint] PDCA envelope save refused: {}", e);
                } else {
                    info!("[checkpoint] PDCA {} envelope saved", role_name);
                }
            }

            let session_msgs_json: String = if let Some(ref bb) = self.blackboard {
                let filter = crate::memory::l2_blackboard::QueryFilter {
                    role: None,
                    cycle_id: Some(cycle_id.to_string()),
                    node_type: Some("AgentTurn".to_string()),
                };
                let nodes = bb
                    .query_nodes_filtered(task_iri, &filter)
                    .unwrap_or_default();
                let msgs: Vec<serde_json::Value> = nodes.iter().filter_map(|n| {
                    let parsed: serde_json::Value = serde_json::from_str(&n.json_ld).ok()?;
                    Some(serde_json::json!({
                        "role": parsed.get("role").and_then(|r| r.as_str()).unwrap_or("assistant"),
                        "content": parsed.get("content").and_then(|c| c.as_str()).unwrap_or(""),
                        "summary": parsed.get("summary").and_then(|s| s.as_str()),
                    }))
                }).collect();
                serde_json::to_string(&msgs).unwrap_or_else(|_| "[]".to_string())
            } else {
                "[]".to_string()
            };

            if let Err(e) = cm.create_ext(
                task_iri,
                &cp_name,
                "[]",
                &session_msgs_json,
                &state_json,
                &tags,
                Some(&role_name),
                None,
                prev_summary.as_deref(),
                cycle_state.as_deref(),
                completed_nodes.as_deref(),
                pending_approvals.as_deref(),
                supplement_data.as_deref(),
                None,
                None,
                None,
            ) {
                warn!("[checkpoint] step_complete save failed: {}", e);
            } else {
                info!("[checkpoint] step_complete_{} saved", role_name);
            }
        }

        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_recursive_sub_cycle<'a>(
        &'a self,
        da_summary: &'a str,
        task_iri: &'a str,
        cycle_id: &'a str,
        parent_step_id: &'a str,
        max_depth: u32,
        current_depth: u32,
        five_w2h: &'a crate::core::five_w2h::Task5W2H,
        five_w2h_iri: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, CoreError>> + Send + 'a>>
    {
        Box::pin(async move {
            // Sub-cycles share the parent task record. A closed parent must
            // not decompose, emit a thought, or dispatch a child objective.
            if self.task_stop_requested(task_iri) {
                return Ok("cancelled".to_string());
            }
            if current_depth > max_depth {
                info!(
                    depth = current_depth,
                    max_depth, "Recursive depth limit reached, stopping sub-cycle"
                );
                return Ok("Recursive depth limit reached".to_string());
            }

            self.emit_sa_thought(
                task_iri,
                &format!(
                    "▶ Recursive sub-cycle (depth {}/{})",
                    current_depth, max_depth
                ),
                "recursive_sub_cycle_start",
            )
            .await;

            let sub_task = SubTask::new(
                &format!(
                    "Decomposing sub-tasks from DA result (depth={})",
                    current_depth
                ),
                parent_step_id,
                current_depth,
            );

            info!(
                sub_task_id = %sub_task.sub_task_id,
                depth = current_depth,
                max_depth,
                "Starting recursive sub-cycle"
            );

            self.emit_sa_thought(
                task_iri,
                &format!(
                    "Decomposing DA result, identifying sub-tasks... (depth {}/{})",
                    current_depth, max_depth
                ),
                "recursive_decompose",
            )
            .await;

            let decompose_prompt = format!(
                r#"You are a task decomposition expert. Below is an execution result summary of a DA (Do Agent). Analyze whether there are sub-tasks that need further execution.

## DA Execution Result
{}

## Task Context
- Original goal: {}
- Current recursion depth: {}/{}

## Output Requirements
Output the list of sub-tasks that need further execution in JSON format. If no further sub-tasks are needed, return an empty array.

```json
{{
  "has_sub_tasks": true/false,
  "sub_tasks": [
    {{
      "objective": "Sub-task objective description",
      "role": "Do",
      "success_criteria": "Success criteria"
    }}
  ]
}}
```

## Evaluation Criteria
1. If the DA result explicitly mentions "still needs...", "next step needs...", etc., there are sub-tasks
2. If the DA result has fully completed the goal with no remaining work, there are no sub-tasks
3. Sub-tasks should be concrete and executable, not abstract
4. Maximum of 3 sub-tasks

Output only JSON."#,
                da_summary, five_w2h.what, current_depth, max_depth,
            );

            let model = self.runner.gateway.get_model("default");
            let messages = vec![crate::gateway::unified_gateway::ChatMessage {
                role: "user".to_string(),
                content: crate::gateway::unified_gateway::ChatContent::text(decompose_prompt),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                reasoning_content: None,
            }];

            let response = self
                .runner
                .gateway
                .chat_with_params(&model, messages, Some(0.3), Some(1000), None, None)
                .await
                .map_err(|e| CoreError::Internal {
                    message: format!("Recursive decomposition LLM call failed: {}", e),
                })?;

            let content = response
                .choices
                .first()
                .and_then(|c| c.message.content.clone())
                .unwrap_or_default();

            let json_str = if content.starts_with('{') {
                content.clone()
            } else if let Some(start) = content.find('{') {
                if let Some(end) = content.rfind('}') {
                    content[start..=end].to_string()
                } else {
                    content.clone()
                }
            } else {
                return Ok("LLM did not return valid decomposition result".to_string());
            };

            #[derive(Deserialize)]
            struct DecomposeResult {
                has_sub_tasks: bool,
                sub_tasks: Vec<SubTaskDef>,
            }

            #[derive(Deserialize)]
            struct SubTaskDef {
                objective: String,
                #[serde(default = "default_role")]
                #[allow(dead_code)]
                role: String,
                success_criteria: String,
            }

            fn default_role() -> String {
                "Do".to_string()
            }

            let parsed: DecomposeResult =
                serde_json::from_str(&json_str).map_err(|e| CoreError::Internal {
                    message: format!("Recursive decomposition JSON parse failed: {}", e),
                })?;

            if !parsed.has_sub_tasks || parsed.sub_tasks.is_empty() {
                info!(
                    depth = current_depth,
                    "No further decomposition needed for DA result"
                );
                self.emit_sa_thought(task_iri,
                &format!("Sub-task decomposition complete: no further decomposition needed (depth {}/{})", current_depth, max_depth),
                "recursive_no_tasks").await;
                return Ok("No further decomposition needed".to_string());
            }

            self.emit_sa_thought(
                task_iri,
                &format!(
                    "Identified {} sub-tasks (depth {}/{})",
                    parsed.sub_tasks.len(),
                    current_depth,
                    max_depth
                ),
                "recursive_tasks_found",
            )
            .await;

            let mut sub_summaries = Vec::new();

            for (idx, sub_def) in parsed.sub_tasks.iter().enumerate() {
                if self.task_stop_requested(task_iri) {
                    return Ok("cancelled".to_string());
                }
                let sub_objective =
                    format!("[recursive depth={}] {}", current_depth, sub_def.objective);
                info!(sub_idx = idx, objective = %sub_def.objective, "Executing recursive sub-task");

                let mut sub_ctx =
                    TaskContext::new(task_iri, &sub_objective, self.max_iterations.min(8))
                        .with_original_task(&sub_def.objective);

                sub_ctx = sub_ctx.with_five_w2h(five_w2h_iri, five_w2h.clone());

                if let Some(ref bb) = self.blackboard {
                    let nodes = bb.query_nodes(task_iri).unwrap_or_default();
                    if !nodes.is_empty() {
                        let summaries: Vec<String> = nodes
                            .iter()
                            .filter_map(|n| {
                                let parsed: serde_json::Value =
                                    serde_json::from_str(&n.json_ld).ok()?;
                                parsed
                                    .get("summary")
                                    .and_then(|s| s.as_str())
                                    .map(String::from)
                            })
                            .collect();
                        if !summaries.is_empty() {
                            sub_ctx = sub_ctx.with_prev_summary(&summaries.join("\n"));
                        }
                    }
                }

                let sub_step = PlanStep {
                    step_id: format!("{}_sub_{}", parent_step_id, idx),
                    role: AgentRole::Do,
                    objective: sub_def.objective.clone(),
                    expected_output: sub_def.success_criteria.clone(),
                    dependencies: vec![parent_step_id.to_string()],
                    tools_allowed: vec![],
                    success_criteria: sub_def.success_criteria.clone(),
                };

                let total = parsed.sub_tasks.len();
                self.emit_sa_thought(
                    task_iri,
                    &format!(
                        "▶ Executing sub-task {}/{}: {} (depth {})",
                        idx + 1,
                        total,
                        sub_def.objective,
                        current_depth
                    ),
                    "recursive_sub_task_start",
                )
                .await;

                let sub_result = self
                    .dispatch_agent(AgentRole::Do, sub_ctx, cycle_id, Some(sub_step), 0)
                    .await?;

                self.emit_sa_thought(
                    task_iri,
                    &format!(
                        "{}/{} sub-task complete [{}]: {}",
                        idx + 1,
                        total,
                        sub_result.status,
                        sub_def.objective
                    ),
                    "recursive_sub_task_end",
                )
                .await;

                if sub_result.status == "success" || sub_result.status == "partial_success" {
                    let icon = if sub_result.status == "success" {
                        "✅"
                    } else {
                        "⚠️"
                    };
                    sub_summaries.push(format!(
                        "### Sub-task {} {}\n{}",
                        idx + 1,
                        icon,
                        sub_result.summary
                    ));

                    if current_depth < max_depth && sub_result.status == "success" {
                        // Only fully successful sub-tasks continue deeper recursion; partial_success continues in upper recursion
                        self.emit_sa_thought(
                            task_iri,
                            &format!(
                                "Entering deeper recursion (depth {}/{})",
                                current_depth + 1,
                                max_depth
                            ),
                            "recursive_deeper",
                        )
                        .await;
                        if self.task_stop_requested(task_iri) {
                            return Ok("cancelled".to_string());
                        }
                        match self
                            .execute_recursive_sub_cycle(
                                &sub_result.summary,
                                task_iri,
                                cycle_id,
                                &format!("{}_sub_{}", parent_step_id, idx),
                                max_depth,
                                current_depth + 1,
                                five_w2h,
                                five_w2h_iri,
                            )
                            .await
                        {
                            Ok(deeper_summary) => {
                                sub_summaries.push(format!(
                                    "#### Deep sub-task (depth={})\n{}",
                                    current_depth + 1,
                                    deeper_summary
                                ));
                            }
                            Err(e) => {
                                warn!(error = %e, "Deep recursive sub-cycle failed");
                            }
                        }
                    }
                } else {
                    sub_summaries.push(format!(
                        "### Sub-task {} ❌\nExecution failed: {}",
                        idx + 1,
                        sub_result.summary
                    ));
                }
            }

            self.emit_sa_thought(
                task_iri,
                &format!(
                    "Recursive sub-cycle complete (depth {}/{})",
                    current_depth, max_depth
                ),
                "recursive_sub_cycle_end",
            )
            .await;
            Ok(sub_summaries.join("\n\n"))
        })
    }
}

/// Awaits every task in order. If the returned future is dropped first (run
/// timeout or cancellation), the tasks still running are aborted: otherwise
/// parallel agents keep calling the LLM after the run ended and its usage was
/// reported (#337). Aborting a finished task is a no-op.
async fn join_all_aborting_on_drop<T>(
    handles: Vec<tokio::task::JoinHandle<T>>,
) -> Vec<Result<T, tokio::task::JoinError>> {
    let _abort_on_drop = AbortOnDrop(handles.iter().map(|h| h.abort_handle()).collect());
    let mut joined = Vec::with_capacity(handles.len());
    for handle in handles {
        joined.push(handle.await);
    }
    joined
}

/// Aborts the wrapped tasks when dropped.
struct AbortOnDrop(Vec<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod plan_policy_tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn failed_plan_does_not_complete_perception_or_dispatch_do() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let l0 = Arc::new(
                crate::memory::l0_store::L0Store::new(
                    dir.path().join("l0").to_string_lossy().as_ref(),
                )
                .unwrap(),
            );
            let l2 = Arc::new(crate::memory::l2_blackboard::Blackboard::new().unwrap());
            let projection = Arc::new(crate::memory::l3_projection::ProjectionEngine::new(
                l2.clone(),
                500,
            ));
            let memory = Arc::new(tokio::sync::Mutex::new(
                crate::memory::memory_manager::MemoryManager::new(
                    l0.clone(),
                    l2.clone(),
                    projection,
                    crate::CoreConfig::default(),
                ),
            ));
            let templates = Arc::new(
                crate::templates::template_engine::TemplateEngine::new(dir.path()).unwrap(),
            );
            let settings = crate::config::settings::GatewaySettings {
                base_url: "http://localhost:3000".into(),
                api_key: "test-key".into(),
                default_model: "deepseek-v4-pro".into(),
                timeout_seconds: 30,
                max_retries: 0,
                retry_base_ms: 500,
                use_responses_api: false,
                model_mapping: Default::default(),
            };
            let runner = Arc::new(crate::core::agent_runner::AgentRunner::new(
                Arc::new(crate::gateway::unified_gateway::UnifiedGateway::new(&settings).unwrap()),
                Arc::new(crate::tools::skill_registry::SkillRegistry::new()),
                l2,
                l0,
                memory,
                templates.clone(),
                Default::default(),
            ));
            let events = Arc::new(crate::core::event_bus::EventBus::new(16));
            let skills = Arc::new(crate::tools::skill_registry::SkillRegistry::new());
            let sa = SupervisorAgent::new(runner, templates, skills, events, 2);
            let plan =
                sa.analyze_task("Build a web application with user authentication and database");
            assert_eq!(plan.steps[0].role, AgentRole::Plan);
            assert_eq!(plan.steps[1].role, AgentRole::Do);
            let wf = crate::core::workflow::adapter::plan_to_workflow(&plan, "iri://task/guard");
            let dag = crate::core::workflow::loader::build_dag(&wf).unwrap();
            let order = crate::core::workflow::loader::topological_order(&dag).unwrap();
            let result = TaskResult {
                task_iri: "iri://task/guard".into(),
                status: "failed".into(),
                verdict: None,
                summary: "Plan force-ended after a disallowed tool call".into(),
                output: Some(serde_json::json!("Partial plan")),
                jsonld_output: None,
                artifacts: vec![],
                errors: vec!["pa_disallowed_tool_call: file_write".into()],
                turn_count: 1,
                tool_call_count: 0,
                five_w2h_updates: None,
                tracked_actions: vec![],
                archive_iri: None,
            };
            let mut prev_summary = None;
            let mut da_output = None;
            let mut last_result = None;
            let mut completed = Default::default();
            let mut skipped = Default::default();
            let mut five_w2h = crate::core::five_w2h::Task5W2H::new("Task", "User task");
            let stopped = sa
                .handle_step_result(
                    result,
                    plan.steps[0].clone(),
                    order[0],
                    0,
                    0,
                    &mut prev_summary,
                    &mut da_output,
                    &mut last_result,
                    &mut completed,
                    &mut skipped,
                    &mut five_w2h,
                    "iri://task/guard",
                    "cycle",
                    &plan,
                    &dag,
                    &order,
                    "iri://task/guard/5w2h",
                )
                .await
                .unwrap()
                .expect("SA must stop before Plan completion and Do dispatch");
            assert_eq!(stopped.status, "failed");
            assert_eq!(stopped.errors, ["pa_disallowed_tool_call: file_write"]);
            assert!(prev_summary.is_none());
            assert!(last_result.is_none());
            assert!(completed.is_empty());
            assert!(da_output.is_none());
        });
    }
}

#[cfg(test)]
mod tracked_action_carry_tests {
    use super::{carry_tracked_actions, collect_tracked_actions};
    use crate::core::agent_runner::TaskResult;
    use crate::core::tracked_action::{ActionStatus, TrackedAction};

    fn action(name: &str) -> TrackedAction {
        TrackedAction {
            action_id: name.into(),
            tool_name: name.into(),
            agent_role: "do".into(),
            duration_secs: 0.0,
            status: ActionStatus::Success,
            files_created: vec![],
            files_modified: vec![],
            files_read: vec![],
            error: Some("secret result".into()),
            tool_args: [("query".into(), serde_json::json!("never persist this"))]
                .into_iter()
                .collect(),
        }
    }

    fn result(name: &str) -> TaskResult {
        TaskResult {
            task_iri: "iri://task/t".into(),
            status: "success".into(),
            verdict: None,
            summary: String::new(),
            output: None,
            jsonld_output: None,
            artifacts: vec![],
            errors: vec![],
            turn_count: 1,
            tool_call_count: 1,
            five_w2h_updates: None,
            tracked_actions: vec![action(name)],
            archive_iri: None,
        }
    }

    #[test]
    fn later_step_keeps_earlier_tool_calls() {
        let mut prior = Some(result("web_search"));
        let mut current = result("file_read");
        carry_tracked_actions(&mut current, &mut prior);
        let names: Vec<_> = current
            .tracked_actions
            .iter()
            .map(|action| action.tool_name.as_str())
            .collect();
        assert_eq!(names, ["web_search", "file_read"]);
    }

    #[test]
    fn parallel_results_keep_every_tool_call() {
        let prior = Some(result("file_read"));
        let results = vec![result("web_search"), result("web_fetch")];
        let actions = collect_tracked_actions(&prior, &results);
        let names: Vec<_> = actions
            .iter()
            .map(|action| action.tool_name.as_str())
            .collect();
        assert_eq!(names, ["file_read", "web_search", "web_fetch"]);
    }
}

#[cfg(test)]
mod abort_on_drop_tests {
    use super::join_all_aborting_on_drop;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    /// N2 (#337): when the run times out or is cancelled, the future waiting
    /// on the parallel agents is dropped, and the agents still running stop
    /// instead of calling the LLM unmetered after the run ended.
    #[tokio::test]
    async fn dropping_the_wait_aborts_the_running_parallel_agents() {
        let finished = Arc::new(AtomicUsize::new(0));
        let handles = (0..3)
            .map(|i| {
                let finished = finished.clone();
                tokio::spawn(async move {
                    // The first agent finishes; the others are still running
                    // when the wait is dropped.
                    let ms = if i == 0 { 1 } else { 300 };
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    finished.fetch_add(1, Ordering::SeqCst);
                })
            })
            .collect::<Vec<_>>();
        let waited = tokio::time::timeout(
            Duration::from_millis(100),
            join_all_aborting_on_drop(handles),
        )
        .await;
        assert!(waited.is_err(), "the wait must have timed out");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            finished.load(Ordering::SeqCst),
            1,
            "agents still running when the wait was dropped must be aborted"
        );
    }

    #[tokio::test]
    async fn waiting_to_the_end_returns_every_result_in_order() {
        let handles = (0..3u32)
            .map(|i| tokio::spawn(async move { i * 10 }))
            .collect::<Vec<_>>();
        let joined: Vec<u32> = join_all_aborting_on_drop(handles)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(joined, vec![0, 10, 20]);
    }
}
