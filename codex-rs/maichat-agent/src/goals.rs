//! User-facing /goal controls use the same per-thread store and retained
//! objective updates as Codex Core. Never synthesize an ordinary user prompt.
use codex_core::CodexThread;
use codex_core::context::UserGoalUpdate;
use codex_protocol::ThreadId;
use codex_protocol::protocol::ThreadGoalStatus as WireStatus;
use codex_state::GoalUpdate;
use codex_state::ThreadGoalStatus;
use serde_json::Value;
use serde_json::json;

pub(crate) async fn control(
    thread: &CodexThread,
    id: ThreadId,
    argument: &str,
) -> anyhow::Result<Value> {
    let argument = argument.trim();
    anyhow::ensure!(argument.len() <= 700 && !argument.contains('\0'));
    let db = thread
        .state_db()
        .ok_or_else(|| anyhow::anyhow!("state unavailable"))?;
    let store = db.thread_goals();
    let prior = store.get_thread_goal(id).await?;
    let (goal, change) = match argument {
        "" | "status" => (prior, None),
        "clear" => {
            if store.delete_thread_goal(id).await?.is_none() {
                return Ok(json!({"goal":null,"cleared":true}));
            }
            (None, Some(UserGoalUpdate::Clear))
        }
        "pause" | "resume" => {
            let old = prior.ok_or_else(|| anyhow::anyhow!("no goal"))?;
            let (status, wire) = if argument == "pause" {
                (ThreadGoalStatus::Paused, WireStatus::Paused)
            } else {
                (ThreadGoalStatus::Active, WireStatus::Active)
            };
            anyhow::ensure!(matches!(
                old.status,
                ThreadGoalStatus::Active | ThreadGoalStatus::Paused
            ));
            let updated = store
                .update_thread_goal(
                    id,
                    GoalUpdate {
                        status: Some(status),
                        objective: None,
                        token_budget: None,
                        expected_goal_id: Some(old.goal_id),
                    },
                )
                .await?
                .ok_or_else(|| anyhow::anyhow!("goal replaced"))?;
            (
                Some(updated),
                Some(UserGoalUpdate::Set {
                    objective: None,
                    status: Some(wire),
                }),
            )
        }
        objective => {
            thread.checkpoint_preparation().await?;
            let goal = store
                .replace_thread_goal(id, objective, ThreadGoalStatus::Active, None)
                .await?;
            (
                Some(goal),
                Some(UserGoalUpdate::Set {
                    objective: Some(objective.to_owned()),
                    status: Some(WireStatus::Active),
                }),
            )
        }
    };
    if let Some(change) = change {
        thread.record_user_goal_update(change).await?;
    }
    Ok(
        json!({"cleared":argument=="clear","goal":goal.map(|g| json!({
            "objective":g.objective,"status":g.status.as_str()
        }))}),
    )
}
