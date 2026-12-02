use anyhow::{anyhow, ensure, Result};
use rmcp::model::TextContent;
use serde_json::Value;

use crate::context_mgmt::{is_compaction_summary, COMPACTION_CONTINUATIONS};
use crate::conversation::message::{Message, MessageContent};
use crate::session::CompactionKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummaryAlgorithm {
    Conversation,
    ToolPair,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RecalculationError {
    #[error("summary recalculation refused: {0}")]
    Target(String),
    #[error("summary recalculation requires one nonempty generated text block")]
    GeneratedOutput,
}

enum SummaryLayout {
    Plain,
    Separate(TextContent),
    Inline {
        original: TextContent,
        separator: String,
        continuation: &'static str,
    },
}

pub(super) struct SummaryTarget {
    pub(super) kind: CompactionKind,
    pub(super) algorithm: SummaryAlgorithm,
    layout: SummaryLayout,
}

fn refusal(message: &str) -> anyhow::Error {
    RecalculationError::Target(message.into()).into()
}

fn summary_text(content: &[MessageContent]) -> Option<Vec<&TextContent>> {
    let mut text = Vec::new();
    for block in content {
        match block {
            MessageContent::Text(block) => text.push(block),
            MessageContent::Thinking(block) if block.signature.is_empty() => {}
            _ => return None,
        }
    }
    Some(text)
}

fn positive_reference(value: &Value) -> Result<i64> {
    value
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .filter(|id| *id > 0)
        .ok_or_else(|| {
            anyhow!("stored compaction lineage contains an invalid occurrence reference")
        })
}

fn lineage_kind(metadata: &Value, reference: i64) -> Result<Option<CompactionKind>> {
    let Some(lineage) = metadata
        .get("operations")
        .and_then(|value| value.get("compaction"))
        .and_then(|value| value.get("lineage"))
    else {
        return Ok(None);
    };
    let kind = match lineage.get("kind").and_then(Value::as_str) {
        Some("proactive") => CompactionKind::Proactive,
        Some("reactive") => CompactionKind::Reactive,
        Some("manual") => CompactionKind::Manual,
        Some("management") => CompactionKind::Management,
        Some("toolPair") => CompactionKind::ToolPair,
        _ => return Err(anyhow!("stored compaction lineage has an invalid kind")),
    };
    let inputs = lineage
        .get("inputs")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("stored compaction lineage has invalid inputs"))?;
    for input in inputs {
        positive_reference(input)?;
    }
    ensure!(
        positive_reference(lineage.get("summary").unwrap_or(&Value::Null))? == reference,
        "stored compaction lineage identifies a different summary occurrence"
    );
    Ok(Some(kind))
}

impl SummaryTarget {
    pub(super) fn prepare(
        message: &Message,
        raw_metadata: &Value,
        reference: i64,
        supplied: Option<SummaryAlgorithm>,
    ) -> Result<Self> {
        let kind = lineage_kind(raw_metadata, reference)?;
        if !is_compaction_summary(message) {
            return Err(refusal(
                "the selected occurrence is not a recognized summary",
            ));
        }
        let text = summary_text(&message.content).ok_or_else(|| {
            refusal("the selected summary contains unsupported non-text or signed content")
        })?;
        if !text.iter().any(|block| !block.text.trim().is_empty()) {
            return Err(refusal("the selected summary is empty"));
        }
        let continuations = text
            .iter()
            .flat_map(|block| {
                COMPACTION_CONTINUATIONS
                    .iter()
                    .flat_map(move |&continuation| {
                        block
                            .text
                            .match_indices(continuation)
                            .map(move |_| continuation)
                    })
            })
            .collect::<Vec<_>>();
        if continuations.len() > 1 {
            return Err(refusal("multiple native continuations are unsupported"));
        }
        let continuation = continuations.first().copied();
        let known = kind.map(|kind| match kind {
            CompactionKind::ToolPair => SummaryAlgorithm::ToolPair,
            _ => SummaryAlgorithm::Conversation,
        });
        if known == Some(SummaryAlgorithm::ToolPair) && continuation.is_some() {
            return Err(refusal(
                "a tool-pair summary cannot contain conversation scaffolding",
            ));
        }
        let algorithm = known
            .or(continuation.map(|_| SummaryAlgorithm::Conversation))
            .or(supplied)
            .ok_or_else(|| {
                refusal("supply summaryType for a marked summary without type evidence")
            })?;
        if supplied.is_some_and(|supplied| supplied != algorithm) {
            return Err(refusal(
                "summaryType disagrees with stored summary evidence",
            ));
        }
        let layout = if let Some(continuation) = continuation {
            let last = text.last().unwrap();
            if text.len() > 1 && last.text == continuation {
                if !text[..text.len() - 1]
                    .iter()
                    .any(|block| !block.text.trim().is_empty())
                {
                    return Err(refusal("a pure continuation is not a summary"));
                }
                SummaryLayout::Separate((**last).clone())
            } else if text.len() == 1 {
                let prefix = last
                    .text
                    .strip_suffix(continuation)
                    .ok_or_else(|| refusal("the native continuation must be terminal"))?;
                let summary = prefix.trim_end_matches(char::is_whitespace);
                if summary.trim().is_empty() {
                    return Err(refusal("a pure continuation is not a summary"));
                }
                SummaryLayout::Inline {
                    original: (**last).clone(),
                    separator: prefix.strip_prefix(summary).unwrap().to_owned(),
                    continuation,
                }
            } else {
                return Err(refusal("unsupported native continuation layout"));
            }
        } else {
            SummaryLayout::Plain
        };
        Ok(Self {
            kind: kind.unwrap_or(match algorithm {
                SummaryAlgorithm::Conversation => CompactionKind::Management,
                SummaryAlgorithm::ToolPair => CompactionKind::ToolPair,
            }),
            algorithm,
            layout,
        })
    }

    pub(super) fn generated_text(generated: &Message) -> Option<&TextContent> {
        let mut text = None;
        for block in &generated.content {
            match block {
                MessageContent::Text(block) if text.is_none() => text = Some(block),
                MessageContent::Thinking(_) | MessageContent::RedactedThinking(_) => {}
                _ => return None,
            }
        }
        text.filter(|block| !block.text.trim().is_empty())
    }

    pub(super) fn rebuild(&self, generated: &Message) -> Result<Vec<MessageContent>> {
        let generated =
            Self::generated_text(generated).ok_or(RecalculationError::GeneratedOutput)?;
        let content = match &self.layout {
            SummaryLayout::Plain => vec![MessageContent::Text(generated.clone())],
            SummaryLayout::Separate(tail) => vec![
                MessageContent::Text(generated.clone()),
                MessageContent::Text(tail.clone()),
            ],
            SummaryLayout::Inline {
                original,
                separator,
                continuation,
            } => {
                let mut replacement = original.clone();
                replacement.text = format!("{}{separator}{continuation}", generated.text);
                vec![MessageContent::Text(replacement)]
            }
        };
        Ok(content)
    }

    pub(super) fn lineage_metadata(
        &self,
        mut metadata: Value,
        reference: i64,
        inputs: &[i64],
    ) -> Result<Value> {
        if metadata.is_null() {
            metadata =
                serde_json::to_value(crate::conversation::message::MessageMetadata::default())?;
        }
        let mut scope = &mut metadata;
        for key in ["operations", "compaction", "lineage"] {
            scope = scope
                .as_object_mut()
                .ok_or_else(|| anyhow!("stored compaction metadata has an invalid object scope"))?
                .entry(key)
                .or_insert_with(|| serde_json::json!({}));
            if scope.is_null() {
                *scope = serde_json::json!({});
            }
        }
        let lineage = scope
            .as_object_mut()
            .ok_or_else(|| anyhow!("stored compaction lineage is not an object"))?;
        lineage.insert("kind".into(), serde_json::to_value(self.kind)?);
        lineage.insert(
            "inputs".into(),
            serde_json::to_value(inputs.iter().map(i64::to_string).collect::<Vec<_>>())?,
        );
        lineage.insert("summary".into(), Value::String(reference.to_string()));
        Ok(metadata)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conversation::message::MessageMetadata;
    use serde_json::json;

    fn marked(text: &str) -> Message {
        Message::assistant()
            .with_text(text)
            .with_metadata(MessageMetadata::agent_only().with_compaction_summary())
    }

    fn lineage(kind: &str) -> Value {
        json!({"operations":{"compaction":{"lineage":{
            "kind":kind,"inputs":["41","44"],"summary":"59","unknown":"retained"
        }}}})
    }

    #[test]
    fn evidence_requires_recognized_summary_and_rejects_conflicts() {
        let plain = marked("old summary");
        assert!(SummaryTarget::prepare(&plain, &Value::Null, 59, None).is_err());
        let pair = SummaryTarget::prepare(&plain, &lineage("toolPair"), 59, None).unwrap();
        assert_eq!(pair.algorithm, SummaryAlgorithm::ToolPair);
        assert!(matches!(pair.kind, CompactionKind::ToolPair));
        let patched = pair
            .lineage_metadata(lineage("toolPair"), 59, &[12, 13])
            .unwrap();
        assert_eq!(
            patched["operations"]["compaction"]["lineage"]["unknown"],
            "retained"
        );
        assert_eq!(
            patched["operations"]["compaction"]["lineage"]["inputs"],
            json!(["12", "13"])
        );
        assert!(SummaryTarget::prepare(
            &plain,
            &lineage("manual"),
            59,
            Some(SummaryAlgorithm::ToolPair)
        )
        .is_err());
        let ordinary = Message::assistant().with_text("ordinary");
        assert!(SummaryTarget::prepare(
            &ordinary,
            &lineage("manual"),
            59,
            Some(SummaryAlgorithm::Conversation)
        )
        .is_err());
        let legacy = Message::assistant()
            .with_text(format!("old\n{}", COMPACTION_CONTINUATIONS[0]))
            .with_metadata(MessageMetadata::agent_only());
        assert!(SummaryTarget::prepare(&legacy, &Value::Null, 59, None).is_ok());
        assert!(SummaryTarget::prepare(&legacy, &lineage("toolPair"), 59, None).is_err());
    }

    #[test]
    fn corrupt_present_lineage_is_not_reclassified() {
        for invalid in [
            Value::Null,
            json!({"kind":"future","inputs":[],"summary":"59"}),
            json!({"kind":"manual","summary":"59"}),
            json!({"kind":"manual","inputs":["0"],"summary":"59"}),
            json!({"kind":"manual","inputs":[],"summary":"60"}),
        ] {
            let raw = json!({"operations":{"compaction":{"lineage":invalid}}});
            let error = SummaryTarget::prepare(
                &marked("old"),
                &raw,
                59,
                Some(SummaryAlgorithm::Conversation),
            )
            .err()
            .unwrap();
            assert!(error.downcast_ref::<RecalculationError>().is_none());
        }
    }

    #[test]
    fn generated_output_requires_one_nonempty_text_block() {
        let target = SummaryTarget::prepare(&marked("old"), &lineage("manual"), 59, None).unwrap();
        for generated in [
            Message::assistant().with_text(" \n"),
            Message::assistant().with_text("one").with_text("two"),
            Message::assistant().with_thinking("unsigned alone", ""),
            Message::assistant().with_thinking("signed alone", "signature"),
            Message::assistant().with_redacted_thinking("opaque alone"),
            Message::assistant()
                .with_tool_request("call", Ok(rmcp::model::CallToolRequestParams::new("tool")))
                .with_text("new"),
        ] {
            assert!(matches!(
                target.rebuild(&generated).unwrap_err().downcast_ref(),
                Some(RecalculationError::GeneratedOutput)
            ));
        }
    }

    #[test]
    fn rebuild_preserves_inline_container_and_separate_tail() {
        let continuation = COMPACTION_CONTINUATIONS[1];
        let mut inline = marked(&format!("old\n \t{continuation}"));
        let MessageContent::Text(original) = &mut inline.content[0] else {
            unreachable!()
        };
        original.meta = Some(rmcp::model::MetaObject(
            json!({"canary":"original"}).as_object().unwrap().clone(),
        ));
        inline
            .content
            .push(MessageContent::thinking("old reasoning", ""));
        let mut generated = Message::assistant().with_text("new");
        let MessageContent::Text(text) = &mut generated.content[0] else {
            unreachable!()
        };
        text.meta = Some(rmcp::model::MetaObject(
            json!({"canary":"generated"}).as_object().unwrap().clone(),
        ));
        generated
            .content
            .insert(0, MessageContent::thinking("new reasoning", "signature"));
        generated
            .content
            .insert(0, MessageContent::redacted_thinking("opaque reasoning"));
        let generated_text = generated.content.last().unwrap().clone();
        let plain = SummaryTarget::prepare(&marked("old"), &lineage("toolPair"), 59, None).unwrap();
        assert_eq!(
            plain.rebuild(&generated).unwrap().as_slice(),
            std::slice::from_ref(&generated_text)
        );
        let target = SummaryTarget::prepare(&inline, &Value::Null, 59, None).unwrap();
        let mut expected = vec![inline.content[0].clone()];
        let MessageContent::Text(text) = &mut expected[0] else {
            unreachable!()
        };
        text.text = format!("new\n \t{continuation}");
        assert_eq!(target.rebuild(&generated).unwrap(), expected);

        let separate = marked("old").with_text(continuation);
        let target = SummaryTarget::prepare(&separate, &Value::Null, 59, None).unwrap();
        assert_eq!(
            target.rebuild(&generated).unwrap(),
            vec![generated_text, separate.content[1].clone(),]
        );
    }

    #[test]
    fn ambiguous_and_signed_layouts_are_refused() {
        let continuation = COMPACTION_CONTINUATIONS[0];
        for invalid in [
            marked(continuation),
            marked(&format!(" \n{continuation}")),
            marked(&format!("old{continuation} trailing")),
            marked(&format!("old{continuation}{continuation}")),
            marked(&format!("old{continuation}")).with_text("trailing"),
            marked("old").with_thinking("signed", "signature"),
            marked("old").with_redacted_thinking("opaque"),
            marked("  "),
        ] {
            assert!(SummaryTarget::prepare(&invalid, &lineage("manual"), 59, None).is_err());
        }
    }
}
