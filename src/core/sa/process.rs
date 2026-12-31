use tracing::{info, instrument, warn};

use crate::core::agent_instance::AgentRole;
use crate::core::agent_runner::{TaskContext, TaskResult};
use crate::CoreError;

use super::agent::SupervisorAgent;
use super::types::*;

impl SupervisorAgent {
    /// Resume an interrupted task from claims-verified PDCA envelopes.
    ///
    /// Only the roles whose completion envelopes match `claims` are skipped.
    /// This prevents completed side-effecting Do steps from being dispatched
    /// again after process re-entry.
    #[instrument(skip(self, user_input, claims), fields(task_iri = %task_iri))]
    pub async fn resume_task(
        &mut self,
        user_input: &str,
        task_iri: &str,
        claims: crate::isolation::IsolationClaims,
    ) -> Result<TaskResult, CoreError> {
        // A cancelled or archived task must not be resumed into another cycle.
        if self.task_stop_requested(task_iri) {
            return Ok(TaskResult::cancelled(task_iri));
        }
        let checkpoints = crate::core::checkpoint::CheckpointManager::with_persistence(
            self.runner.l0_store.clone(),
        );
        let resumed = checkpoints
            .read_pdca_resume(task_iri, Some(&claims))?
            .ok_or_else(|| CoreError::Internal {
                message: format!("No successful PDCA envelope found for task {}", task_iri),
            })?;

        info!(
            task_iri = %task_iri,
            last_step = ?resumed.last_successful.step,
            completed_steps = ?resumed.completed_steps,
            "Resuming task from verified PDCA envelope"
        );
        self.isolation_claims = Some(claims);
        let (identity_user, identity_tenant) = self.read_task_identity(task_iri);
        let ctx = TaskContext::new(task_iri, user_input, self.max_iterations)
            .with_identity(identity_user, identity_tenant)
            .with_resumed_messages(Vec::new(), 0, 0)
            .with_resumed_pdca_steps(resumed.completed_steps);
        self.process_task_with_context(user_input, task_iri, ctx)
            .await
    }

    #[instrument(skip(self, user_input), fields(task_iri = %task_iri))]
    pub async fn process_task(
        &mut self,
        user_input: &str,
        task_iri: &str,
    ) -> Result<TaskResult, CoreError> {
        // F1 多租户接线：从 blackboard 读取 HTTP 层写入的 user_id/tenant_id，
        // 注入 TaskContext，使身份血缘从 HTTP 入口贯穿 PA→DA→CA 全链路 session。
        let (identity_user, identity_tenant) = self.read_task_identity(task_iri);
        let mut ctx = TaskContext::new(task_iri, user_input, self.max_iterations)
            .with_identity(identity_user, identity_tenant);
        if let Some(claims) = self.isolation_claims.clone() {
            ctx = ctx.with_isolation_claims(claims);
        }
        self.process_task_with_context(user_input, task_iri, ctx)
            .await
    }

    /// Process task with custom TaskContext, supports resume mode
    #[instrument(skip(self, user_input, ctx), fields(task_iri = %task_iri))]
    pub async fn process_task_with_context(
        &mut self,
        user_input: &str,
        task_iri: &str,
        ctx: TaskContext,
    ) -> Result<TaskResult, CoreError> {
        // Leave before any cycle, node, or event write when the task is
        // already cancelled or archived.
        if self.task_stop_requested(task_iri) {
            return Ok(TaskResult::cancelled(task_iri));
        }
        // A caller may supply claims on TaskContext directly. Keep the SA's
        // verified boundary in sync so every PDCA step inherits them.
        if let Some(claims) = ctx.isolation_claims.clone() {
            self.isolation_claims = Some(claims);
        }
        if let Some(ctx_now) = crate::observability::current_context() {
            if let Some(id) = ctx_now.invocation_id {
                crate::observability::runtime()
                    .timelines
                    .set_task_iri(&id, task_iri);
            }
        }
        let cycle_id = self.start_cycle(user_input, task_iri).await?;

        let mut five_w2h = self.extract_5w2h_from_input(user_input).await;
        if crate::observability::permanent_llm_config_error_seen() {
            return self
                .finish_unsuccessful_task(
                    task_iri,
                    TaskResult::failed(
                        task_iri,
                        "llm_not_configured: gateway/provider API key is empty; outbound LLM HTTP skipped",
                        "llm_not_configured",
                    ),
                    false,
                )
                .await;
        }
        let task_id = task_iri
            .strip_prefix("iri://task/")
            .unwrap_or_else(|| task_iri.strip_prefix("iri://").unwrap_or(task_iri));
        let five_w2h_iri = format!("iri://task/{}/5w2h", task_id);

        // A3: Calculate task_embedding from 5W2H → set to relevance_tracker
        if let Some(ref embedder) = self.embedder {
            let task_text = format!("{}\n{}", five_w2h.what, five_w2h.why.description);
            if let Ok(task_emb) = embedder.embed(&task_text).await {
                self.relevance_tracker.set_task_context(task_emb);
            }
        }

        // Inject current working directory as execution environment, so LLM knows where to create files
        if five_w2h
            .where_
            .as_ref()
            .and_then(|w| w.execution_environment.as_ref())
            .is_none()
        {
            if let Ok(cwd) = std::env::current_dir() {
                let cwd_str = cwd.to_string_lossy().to_string();
                five_w2h = five_w2h.with_where(crate::core::five_w2h::WhereDetail {
                    data_sources: vec![],
                    execution_environment: Some(cwd_str),
                    target_repository: None,
                    target_branch: None,
                });
            }
        }

        // Fill missing 5W2H dimensions before PA dispatch (SA phase), not at CA stage.
        five_w2h.derive_defaults(self.max_iterations, self.max_pdca_cycles);

        if let Ok(json_ld) = five_w2h.to_json_ld(task_iri) {
            if self.task_stop_requested(task_iri) {
                return Ok(TaskResult::cancelled(task_iri));
            }
            let _ = self
                .runner
                .l0_store
                .store(&five_w2h_iri, &json_ld.to_string());
            let cfg = crate::CoreConfig::default();
            if let Some(ref bb) = self.blackboard {
                if bb
                    .write_node(&five_w2h_iri, &json_ld.to_string(), &cfg)
                    .is_ok()
                {
                    tracing::debug!(five_w2h_iri = %five_w2h_iri, "5W2H written to blackboard");
                    let route = self.type_router.get_route("task:5W2H");
                    if let Some(route) = route {
                        for event in &route.events {
                            let _ = self
                                .event_bus
                                .emit(task_iri, event, "system:sa", &five_w2h_iri)
                                .await;
                        }
                    }
                }
            }
            tracing::info!(task_iri = %task_iri, what = %five_w2h.what, "5W2H initialization complete");
        }

        let perception_hints = self
            .perception
            .on_task_start(user_input, task_iri)
            .map(|a| a.relevant_experience_hints)
            .unwrap_or_default();

        // Unified execution path: build ExecutionPlan from JSON-LD workflow or LLM
        let mut plan = if let Some(ref wf_jsonld) = ctx.workflow_jsonld {
            info!(task_iri = %task_iri, "Using JSON-LD workflow mode — converting through adapter to ExecutionPlan");
            let def =
                crate::core::workflow::loader::load_workflow_jsonld(wf_jsonld).map_err(|e| {
                    CoreError::Internal {
                        message: format!("Workflow parsing failed: {}", e),
                    }
                })?;
            let dag = crate::core::workflow::loader::build_dag(&def).map_err(|e| {
                CoreError::Internal {
                    message: format!("DAG build failed: {}", e),
                }
            })?;
            let mut plan =
                crate::core::workflow::adapter::dag_to_execution_plan(&dag, &def, task_iri);
            plan.dag_jsonld = Some(wf_jsonld.clone());
            plan
        } else if ctx.resumed_messages.is_some() {
            self.build_resume_plan()
        } else {
            self.analyze_task_with_llm(user_input, &five_w2h, &perception_hints)
                .await
        };
        if crate::observability::permanent_llm_config_error_seen() {
            return self
                .finish_unsuccessful_task(
                    task_iri,
                    TaskResult::failed(
                        task_iri,
                        "llm_not_configured: gateway/provider API key is empty; outbound LLM HTTP skipped",
                        "llm_not_configured",
                    ),
                    false,
                )
                .await;
        }

        // ── Verify-first optimization ──
        // When workspace has existing files and plan is non-trivial:
        // prepend CA→AA to check existing code first, store original as fallback_steps.
        // execute_plan returns "failed" if verify CA fails → retry loop uses fallback_steps.
        if !plan.verify_first
            && ctx.workspace_file_summary.is_some()
            && ctx.resumed_messages.is_none()
            && ctx.workflow_jsonld.is_none()
            && plan.steps.len() >= 2
            && plan
                .steps
                .iter()
                .any(|s| matches!(s.role, AgentRole::Plan | AgentRole::Do))
        {
            let ws_summary = ctx
                .workspace_file_summary
                .as_deref()
                .unwrap_or("workspace has files");
            plan.fallback_steps = plan.steps.clone();
            plan.verify_first = true;

            let verify_ca = PlanStep {
                step_id: "verify_ca".to_string(),
                role: AgentRole::Check,
                objective: format!(
                    "Check if existing workspace files already satisfy the task requirement.\n\
                     Workspace inventory: {}\n\
                     If existing code meets requirements, report VERIFIED-PASS with evidence.\n\
                     If not, report what is missing or needs modification.",
                    ws_summary
                ),
                expected_output:
                    "Verification result: PASS (existing code sufficient) or FAIL (list gaps)"
                        .to_string(),
                dependencies: vec![],
                tools_allowed: vec![],
                success_criteria: "Clear pass/fail verdict with evidence from workspace"
                    .to_string(),
            };
            let verify_aa = PlanStep {
                step_id: "verify_aa".to_string(),
                role: AgentRole::Act,
                objective: "Evaluate verification results. If existing code already satisfies requirements, confirm task complete. Otherwise indicate full execution is needed.".to_string(),
                expected_output: "Final verdict: task already done vs needs full execution".to_string(),
                dependencies: vec!["verify_ca".to_string()],
                tools_allowed: vec![],
                success_criteria: "Decision clear with justification".to_string(),
            };
            // Store original description, prepend verify steps
            let original_desc = plan.description.clone();
            plan.steps = vec![verify_ca, verify_aa];
            plan.agent_sequence = vec![AgentRole::Check, AgentRole::Act];
            plan.description = format!(
                "[Verify-first] Check existing workspace code before full PDCA. Fallback: {}",
                original_desc
            );

            info!(task_iri = %task_iri, ws = %ws_summary, "Verify-first: CA→AA prepended, fallback_steps={}", plan.fallback_steps.len());
        }

        // Adapt relevance tracker decay λ to task complexity
        self.relevance_tracker
            .adapt_to_complexity(&plan.task_complexity);

        let step_roles: Vec<String> = plan.steps.iter().map(|s| format!("{:?}", s.role)).collect();
        self.emit_sa_thought(
            task_iri,
            &format!(
                "Task classified. Plan: {} ({} steps: {})",
                plan.description,
                plan.steps.len(),
                step_roles.join(" → ")
            ),
            "plan_created",
        )
        .await;

        if let Some(cycle) = self.active_cycles.get_mut(&cycle_id) {
            cycle.phase = CyclePhase::Executing;
            cycle
                .phase_history
                .push(format!("Plan: {}", plan.description));
        }

        let mut pending_interventions: Vec<crate::perception::proactive_engine::InterventionPlan> =
            Vec::new();
        if let Some(ref mut receiver) = self.event_receiver {
            while let Ok(event) = receiver.try_recv() {
                if event.task_iri != task_iri {
                    continue;
                }
                match event.event_type.as_str() {
                    "INTERVENTION_REQUIRED" => {
                        if let Ok(plan) = serde_json::from_str::<
                            crate::perception::proactive_engine::InterventionPlan,
                        >(&event.payload)
                        {
                            pending_interventions.push(plan);
                        }
                    }
                    "DEADLINE_APPROACHING" => {
                        warn!("Deadline approaching, marking task as urgent");
                    }
                    "HUMAN_APPROVAL_RESULT" => {
                        let request_id = serde_json::from_str::<serde_json::Value>(&event.payload)
                            .ok()
                            .and_then(|result| {
                                result
                                    .get("request_id")
                                    .and_then(|value| value.as_str())
                                    .map(str::to_owned)
                            })
                            .unwrap_or_default();
                        if request_id.is_empty() {
                            continue;
                        }
                        if let Some(result) = super::intervention::matching_approval_result(
                            &event,
                            task_iri,
                            &request_id,
                        ) {
                            let approved = result
                                .get("approved")
                                .and_then(|value| value.as_bool())
                                .unwrap_or(false);
                            self.pending_approvals
                                .lock()
                                .await
                                .insert(request_id.clone(), approved);
                            info!(request_id = %request_id, approved = %approved, "Received human approval result");
                        }
                    }
                    "AGENT_ERROR" => {
                        let plan = self
                            .perception
                            .on_agent_blocked(&event.source_agent_iri, task_iri);
                        if plan.should_interrupt {
                            pending_interventions.push(plan);
                        }
                    }
                    "THRESHOLD_EXCEEDED" => {
                        if let Ok(payload) =
                            serde_json::from_str::<serde_json::Value>(&event.payload)
                        {
                            let plan = self.perception.on_quality_degradation(&payload, task_iri);
                            if plan.should_interrupt {
                                pending_interventions.push(plan);
                            }
                        }
                    }
                    "CYCLE_ITERATION" => {
                        if let Ok(payload) =
                            serde_json::from_str::<serde_json::Value>(&event.payload)
                        {
                            let plan = self.perception.on_progress_anomaly(&payload, task_iri);
                            if plan.should_interrupt {
                                pending_interventions.push(plan);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        for plan in pending_interventions {
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(self.execution_timeout_secs),
                self.execute_intervention(plan, task_iri),
            )
            .await;
        }

        // ── Outer SA-level PDCA retry loop ──
        // Ensure at least 2 cycles when verify_first is active
        // (cycle 0 = verify-first CA→AA, cycle 1+ = fallback PDCA)
        let max_cycles = if plan.verify_first {
            (self.max_pdca_cycles.max(1)).max(2)
        } else {
            self.max_pdca_cycles.max(1)
        };
        let mut cycle_feedback: Option<String> = None;
        let mut final_result: Option<TaskResult> = None;
        let mut verify_still_needs_execution = false;

        for cycle_num in 0..max_cycles {
            // Each PDCA cycle is its own checkpoint. A cancel observed
            // between cycles must not start the next plan or write the
            // next cycle's nodes.
            if self.task_stop_requested(task_iri) {
                return Ok(TaskResult::cancelled(task_iri));
            }
            let resumed = if cycle_num == 0 {
                ctx.resumed_messages.clone()
            } else {
                None
            };

            // On retry after verify-first failed, switch to fallback_steps (full PDCA)
            let current_plan =
                if cycle_num >= 1 && plan.verify_first && !plan.fallback_steps.is_empty() {
                    let mut fb = plan.clone();
                    fb.steps = plan.fallback_steps.clone();
                    fb.verify_first = false;
                    fb.agent_sequence = fb.steps.iter().map(|s| s.role).collect();
                    fb.description = format!(
                    "Fallback PDCA (verify-first CA did not pass): {}",
                    plan.description.trim_start_matches(
                        "[Verify-first] Check existing workspace code before full PDCA. Fallback: "
                    )
                );
                    fb
                } else {
                    plan.clone()
                };

            info!(
                task_iri = %task_iri,
                cycle_num = cycle_num + 1,
                max_cycles = max_cycles,
                has_feedback = cycle_feedback.is_some(),
                "Starting SA-level PDCA cycle"
            );

            if let Some(ref _feedback) = cycle_feedback {
                self.emit_sa_thought(
                    task_iri,
                    &format!(
                        "⚠️ AA did not pass cycle #{} — restarting PDCA with feedback",
                        cycle_num + 1
                    ),
                    "pdca_retry_start",
                )
                .await;
            } else {
                self.emit_sa_thought(
                    task_iri,
                    &format!("Starting PDCA cycle {}/{}", cycle_num + 1, max_cycles),
                    "pdca_cycle_start",
                )
                .await;
            }

            let result = self
                .execute_plan(
                    current_plan,
                    task_iri,
                    user_input,
                    five_w2h.clone(),
                    &five_w2h_iri,
                    resumed,
                    cycle_feedback.clone(),
                    ctx.resumed_pdca_steps.clone(),
                )
                .await?;
            if result.status == "cancelled" || result.status == "canceled" {
                return Ok(result);
            }

            // Verify-first: the AA's finish action hardcodes status "success" even when it
            // concluded full execution is needed, so that status is unusable here. Only treat
            // a verify-first cycle as complete when the AA verdict explicitly confirms the
            // task is already done; otherwise fall through to the retry loop which runs the
            // stored fallback_steps (full PDCA) on the next cycle.
            let needs_execution_after_verify =
                cycle_num == 0 && plan.verify_first && verify_aa_needs_execution(&result);
            if plan.verify_first && cycle_num == 0 {
                super::record_verify_gate(needs_execution_after_verify);
            }
            if needs_execution_after_verify {
                verify_still_needs_execution = true;
            } else if crate::core::terminal_status::is_success_status(&result.status) {
                verify_still_needs_execution = false;
            }

            if !crate::gateway::should_retry_pdca_after_failure(
                &result.status,
                &result.summary,
                &result.errors,
            ) {
                info!(
                    task_iri = %task_iri,
                    cycle_num = cycle_num + 1,
                    "PDCA stopped after a permanent LLM configuration error"
                );
                final_result = Some(result);
                break;
            }

            if result.status == "success" && !needs_execution_after_verify {
                info!(task_iri = %task_iri, cycle_num = cycle_num + 1, "PDCA cycle passed");
                self.emit_sa_thought(
                    task_iri,
                    &format!("✅ PDCA cycle #{} passed — task complete", cycle_num + 1),
                    "pdca_cycle_passed",
                )
                .await;

                if let Some(scheduler) = &self.scheduler {
                    if let Err(error) = scheduler
                        .on_task_complete(task_iri, &self.runner.l0_store)
                        .await
                    {
                        warn!(
                            task_iri = %task_iri,
                            error = %error,
                            "Scheduler completion handling failed"
                        );
                        return Err(error);
                    }
                }
                return Ok(result);
            }

            let evidence = format!(
                "{} {} {}",
                result.status,
                result.summary,
                result.errors.join(" ")
            );
            let non_retryable = crate::core::terminal_status::is_non_retryable_error(&evidence);
            let last_cycle = cycle_num + 1 >= max_cycles;
            if last_cycle || non_retryable {
                if non_retryable {
                    info!(
                        task_iri = %task_iri,
                        cycle_num = cycle_num + 1,
                        error_class = crate::core::terminal_status::classify_error_text(&evidence),
                        "PDCA stopped on a non-retryable failure"
                    );
                } else {
                    info!(task_iri = %task_iri, cycle_num = cycle_num + 1, "All PDCA cycles exhausted");
                    self.emit_sa_thought(
                        task_iri,
                        &format!(
                            "⚠️ All {} PDCA cycles completed without full pass — returning last result",
                            max_cycles
                        ),
                        "pdca_cycles_exhausted",
                    )
                    .await;
                }
                final_result = Some(result);
                break;
            }

            let backoff_ms = 200u64.saturating_mul(1u64 << cycle_num.min(4));
            tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;

            cycle_feedback = Some(format!(
                "PDCA Cycle #{} result:\nStatus: {}\n\nAA Evaluation:\n{}\n\n---\nPlease analyze the issues above and create an improved approach.",
                cycle_num + 1, result.status, result.summary
            ));
            final_result = Some(result);
        }

        let result = final_result.unwrap_or_else(|| TaskResult {
            task_iri: task_iri.to_string(),
            status: "failed".to_string(),
            verdict: None,
            summary: "All PDCA cycles exhausted without success".to_string(),
            output: None,
            jsonld_output: None,
            artifacts: Vec::new(),
            errors: Vec::new(),
            turn_count: 0,
            tool_call_count: 0,
            five_w2h_updates: None,
            tracked_actions: Vec::new(),
            archive_iri: None,
        });
        self.finish_unsuccessful_task(task_iri, result, verify_still_needs_execution)
            .await
    }

    /// Close a finished run that did not succeed, including a permanent LLM
    /// configuration stop. The task record is archived `failed` before the
    /// working subtree is released.
    async fn finish_unsuccessful_task(
        &self,
        task_iri: &str,
        mut result: TaskResult,
        verify_still_needs_execution: bool,
    ) -> Result<TaskResult, CoreError> {
        if verify_still_needs_execution
            && crate::core::terminal_status::is_success_status(&result.status)
        {
            result.status = "failed".to_string();
            result.summary = if result.summary.trim().is_empty() {
                "Verify-first required execution and no later cycle completed".to_string()
            } else {
                format!(
                    "Verify-first required execution and no later cycle completed: {}",
                    result.summary
                )
            };
        }
        if !crate::core::terminal_status::is_success_status(&result.status) {
            let evidence = format!("{} {}", result.status, result.summary);
            let error_class = crate::core::terminal_status::error_class_for_result(
                &result.status,
                &result.summary,
            )
            .unwrap_or("task_failed");
            if result.status != "cancelled" && result.status != "canceled" {
                result.status = "failed".to_string();
            }
            if !result.errors.iter().any(|item| item == error_class) {
                result.errors.push(error_class.to_string());
            }
            if result.summary.trim().is_empty() {
                result.summary = format!("Task failed ({error_class})");
            }
            if let Some(scheduler) = &self.scheduler {
                if let Err(error) = scheduler
                    .on_task_failed(
                        task_iri,
                        &self.runner.l0_store,
                        &result.summary,
                        error_class,
                    )
                    .await
                {
                    warn!(
                        task_iri = %task_iri,
                        error = %error,
                        "Scheduler failure handling failed"
                    );
                    return Err(error);
                }
            }
            let _ = evidence;
        }
        Ok(result)
    }

    /// 从 blackboard 中的任务节点提取 HTTP 层写入的 user_id 与 tenant_id。
    /// 返回 `(user_id, tenant_id)`，字段缺失时为 `None`。
    fn read_task_identity(&self, task_iri: &str) -> (Option<String>, Option<String>) {
        let Some(ref bb) = self.blackboard else {
            return (None, None);
        };
        let Ok(Some(node)) = bb.read_node(task_iri) else {
            return (None, None);
        };
        let v: serde_json::Value = serde_json::from_str(&node.json_ld).unwrap_or_default();
        let user_id = v.get("user_id").and_then(|s| s.as_str()).map(String::from);
        let tenant_id = v
            .get("tenant_id")
            .and_then(|s| s.as_str())
            .map(String::from);
        (user_id, tenant_id)
    }
}
