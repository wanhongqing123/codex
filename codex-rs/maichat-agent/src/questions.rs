//! Routing for original live Core prompt handles. Serialized history cannot
//! recreate a ReplyTo, and keeping UI metadata does not create another waiter.
use crate::MaichatAgentCommands;
use codex_core::ReplyTo;
use codex_protocol::request_user_input::{
    RequestUserInputAnswer, RequestUserInputEvent, RequestUserInputQuestion,
    RequestUserInputResponse,
};
use serde::Serialize;
use std::collections::HashMap;
use tokio::sync::Mutex;

#[derive(Clone, Serialize)]
pub(crate) struct LiveQuestion {
    pub id: String,
    pub call_id: String,
    pub turn_id: String,
    pub questions: Vec<RequestUserInputQuestion>,
}
struct Pending {
    display: LiveQuestion,
    reply: ReplyTo<RequestUserInputResponse>,
}
#[derive(Default)]
pub(crate) struct Questions {
    entries: Mutex<HashMap<String, Pending>>,
}
impl Questions {
    pub async fn bind(
        &self,
        commands: &MaichatAgentCommands,
        request: &RequestUserInputEvent,
    ) -> anyhow::Result<
        Option<(
            LiveQuestion,
            impl std::future::Future<Output = ()> + Send + 'static,
        )>,
    > {
        let Some(id) = request.reply_id.map(|id| id.to_string()) else {
            return Ok(None);
        };
        let mut entries = self.entries.lock().await;
        if entries.contains_key(&id) {
            return Ok(None);
        }
        let Some(reply) = commands.question_reply(request).await else {
            return Ok(None);
        };
        // Binding then dropping an over-budget prompt releases its original
        // Core wait; refusing it must not leave a model tool hanging forever.
        anyhow::ensure!(entries.len() < 64, "Live question delivery budget exceeded");
        let closed = reply.closed();
        let display = LiveQuestion {
            id: id.clone(),
            call_id: request.call_id.clone(),
            turn_id: request.turn_id.clone(),
            questions: request.questions.clone(),
        };
        entries.insert(
            id,
            Pending {
                display: display.clone(),
                reply,
            },
        );
        Ok(Some((display, closed)))
    }
    pub async fn remove_closed_and_publish(&self, id: &str, publish: impl FnOnce()) {
        let mut entries = self.entries.lock().await;
        entries.remove(id);
        // Metadata replay and withdrawal share this publication fence. A view
        // reopening during Stop must never receive a snapshot after its close.
        publish();
    }
    pub async fn publish_snapshot(&self, mut publish: impl FnMut(&LiveQuestion)) {
        let entries = self.entries.lock().await;
        for entry in entries.values() {
            publish(&entry.display);
        }
    }
    pub async fn answer(&self, id: &str, answers: Vec<Vec<String>>) -> anyhow::Result<()> {
        let mut entries = self.entries.lock().await;
        let entry = entries
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("Question is no longer live"))?;
        anyhow::ensure!(
            answers.len() == entry.display.questions.len(),
            "Question field count mismatch"
        );
        let response = RequestUserInputResponse {
            answers: entry
                .display
                .questions
                .iter()
                .zip(answers)
                .map(|(question, answers)| {
                    (question.id.clone(), RequestUserInputAnswer { answers })
                })
                .collect(),
        };
        let entry = entries
            .remove(id)
            .expect("entry checked under the same lock");
        drop(entries);
        entry.reply.send(response).await?;
        Ok(())
    }
}
