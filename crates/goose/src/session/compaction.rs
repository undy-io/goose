use crate::conversation::message::MessageMetadata;
use crate::conversation::Conversation;
use serde::Serialize;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionKind {
    Proactive,
    Reactive,
    Manual,
    ToolPair,
}

#[derive(Debug, Clone)]
pub struct CompactionWrite {
    pub conversation: Conversation,
    pub original_references: Vec<i64>,
    pub input_references: Vec<i64>,
    pub summary_index: usize,
    pub kind: CompactionKind,
}

pub(crate) fn clear_compaction_lineage(metadata: &mut MessageMetadata) {
    let Some(operations) = metadata.operations.as_mut() else {
        return;
    };
    let Some(notes) = operations.get_mut("compaction") else {
        return;
    };
    notes.remove("lineage");
    if notes.is_empty() {
        operations.remove("compaction");
    }
    if operations.is_empty() {
        metadata.operations = None;
    }
}
