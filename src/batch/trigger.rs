use std::sync::Arc;

use jiff::Timestamp;
use parking_lot::RwLock;
use tokio::sync::broadcast;
use tracing::{debug, warn};

use crate::batch::types::{TriggerConfig, TriggerReason, TriggerType};
use crate::batch::window::SlidingWindow;
use crate::core::event_bus::EventBus;

#[derive(Debug, Clone)]
pub struct CronSchedule {
    pub job_id: String,
    pub expression: String,
    pub one_shot: bool,
}

impl CronSchedule {
    /// Parse a cron-ish expression and compute the next trigger time.
    /// Supports simplified format: "*/N * * * * *" (seconds granularity)
    pub fn next_after(&self, from: Timestamp) -> Option<Timestamp> {
        parse_cron_next(&self.expression, from)
    }
}

/// Parse a simplified cron expression and return the next occurrence after `from`.
/// Format: "sec min hour day month weekday"
/// We only support "*/N" and fixed numbers at the seconds position for batch usage.
fn parse_cron_next(expression: &str, from: Timestamp) -> Option<Timestamp> {
    let parts: Vec<&str> = expression.split_whitespace().collect();
    if parts.is_empty() {
        return None;
    }

    // Only parse seconds field: "*/N" or fixed second
    let sec_part = parts[0];
    let interval_secs = if let Some(n) = sec_part.strip_prefix("*/") {
        n.parse::<i64>().ok()
    } else {
        sec_part.parse::<i64>().ok()
    }?;

    if interval_secs <= 0 {
        return None;
    }

    // Find the next multiple of interval_secs from the epoch
    let timestamp = from.as_second();
    let remainder = timestamp % interval_secs;
    let next = if remainder == 0 {
        timestamp
    } else {
        timestamp + interval_secs - remainder
    };

    // If the calculated time is in the past or too close (< 1s), add one interval
    let next = if next <= timestamp {
        next + interval_secs
    } else {
        next
    };

    jiff::Timestamp::from_second(next).ok()
}

pub struct TriggerSystem {
    triggers: Vec<TriggerConfig>,
    window: Arc<RwLock<SlidingWindow>>,
    last_execution: Timestamp,
    cron_schedules: Vec<CronSchedule>,
}

impl TriggerSystem {
    pub fn new(triggers: Vec<TriggerConfig>, window: Arc<RwLock<SlidingWindow>>) -> Self {
        let cron_schedules: Vec<CronSchedule> = triggers
            .iter()
            .filter_map(|t| match &t.trigger_type {
                TriggerType::CronSchedule(expr) => Some(CronSchedule {
                    job_id: format!("cron_{}", uuid::Uuid::new_v4().hyphenated()),
                    expression: expr.clone(),
                    one_shot: false,
                }),
                _ => None,
            })
            .collect();

        Self {
            triggers,
            window,
            last_execution: Timestamp::now(),
            cron_schedules,
        }
    }

    pub async fn evaluate(&self) -> Vec<TriggerReason> {
        let mut reasons = Vec::new();

        for trigger in &self.triggers {
            match &trigger.trigger_type {
                TriggerType::WindowFull => {
                    let win = self.window.read();
                    let reason = win.should_trigger();
                    match reason {
                        TriggerReason::NotReady => continue,
                        r => reasons.push(r),
                    }
                }

                TriggerType::CronSchedule(_) => {
                    for cron in &self.cron_schedules {
                        if let Some(next) = cron.next_after(self.last_execution) {
                            if next <= Timestamp::now() {
                                reasons.push(TriggerReason::TimeElapsed {
                                    elapsed_secs: Timestamp::now()
                                        .duration_since(self.last_execution)
                                        .as_secs()
                                        as u64,
                                    max_secs: 0,
                                });
                            }
                        }
                    }
                }

                TriggerType::IntentShift => {
                    let win = self.window.read();
                    let threshold = trigger
                        .params
                        .get("threshold")
                        .and_then(|v| v.parse::<f64>().ok())
                        .unwrap_or(0.6);

                    if let Some((from, to)) = win.detect_intent_shift(threshold) {
                        reasons.push(TriggerReason::IntentShift { from, to });
                    }
                }

                TriggerType::MessageThreshold(threshold) => {
                    let win = self.window.read();
                    if win.len() >= *threshold {
                        reasons.push(TriggerReason::WindowFull {
                            count: win.len(),
                            max: *threshold,
                        });
                    }
                }

                TriggerType::CustomEvent(event_type) => {
                    // Custom events are handled externally via listen_to
                    // The evaluation here just checks if any pending custom event exists
                    // Currently a no-op; events are received via the listener
                    debug!("CustomEvent trigger {} pending evaluation", event_type);
                }
            }
        }

        reasons
    }

    pub fn listen_to(&mut self, event_bus: &EventBus, event_types: Vec<String>) {
        if event_types.is_empty() {
            return;
        }

        let window = self.window.clone();
        let mut rx = event_bus.subscribe();

        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(event) => {
                        if event_types.contains(&event.event_type) {
                            debug!(
                                event_type = %event.event_type,
                                "TriggerSystem received custom event"
                            );
                            // Wake up via a trigger on the window
                            let _win = window.write();
                            // Add a synthetic entry so the window can detect it
                            // Actual re-evaluation is triggered by the manager polling
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("TriggerSystem lagged by {} events", n);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    pub fn next_scheduled_run(&self) -> Option<Timestamp> {
        let now = Timestamp::now();
        self.cron_schedules
            .iter()
            .filter_map(|c| c.next_after(now))
            .min()
    }

    pub fn last_execution(&self) -> Timestamp {
        self.last_execution
    }

    pub fn update_last_execution(&mut self, time: Timestamp) {
        self.last_execution = time;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cron_next_after() {
        let base = jiff::Timestamp::from_second(1000).ok().unwrap(); // some known timestamp

        // */5 seconds
        let next = parse_cron_next("*/5", base).unwrap();
        let diff = next.as_second() - base.as_second();
        assert!(
            diff > 0 && diff <= 5,
            "Expected next within 5s, got diff={}",
            diff
        );

        // */10 seconds
        let base2 = jiff::Timestamp::from_second(1003).ok().unwrap();
        let next2 = parse_cron_next("*/10", base2).unwrap();
        assert_eq!(next2.as_second() % 10, 0, "Should land on a multiple of 10");
    }

    #[test]
    fn test_cron_at_exact_second() {
        let base = jiff::Timestamp::from_second(100).ok().unwrap();
        let next = parse_cron_next("*/30", base).unwrap();
        assert_eq!(
            next.as_second(),
            120,
            "Next multiple of 30 after 100 is 120"
        );
    }

    #[test]
    fn test_cron_invalid_expression() {
        let base = Timestamp::now();
        assert!(parse_cron_next("", base).is_none());
        assert!(parse_cron_next("invalid", base).is_none());
    }
}
