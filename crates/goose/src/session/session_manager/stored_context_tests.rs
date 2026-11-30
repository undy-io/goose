use super::*;
use tempfile::TempDir;

async fn session(sm: &SessionManager) -> String {
    sm.create_session(
        PathBuf::from("/tmp/stored-context"),
        "Stored context".into(),
        SessionType::User,
        GooseMode::default(),
    )
    .await
    .unwrap()
    .id
}

fn failure<T: std::fmt::Debug>(result: Result<T>) -> StoredContextError {
    result.unwrap_err().downcast().unwrap()
}

fn texts(page: &StoredMessagePage) -> Vec<String> {
    page.messages
        .iter()
        .map(|m| m.message.as_concat_text())
        .collect()
}

fn orders(page: &StoredMessagePage) -> Vec<i64> {
    page.messages.iter().map(|m| m.order).collect()
}

#[tokio::test]
async fn migration_preserves_occurrences_and_backfills_timestamp_order() {
    let dir = TempDir::new().unwrap();
    let sm = SessionManager::new(dir.path().into());
    let first = session(&sm).await;
    let second = session(&sm).await;
    for id in [&first, &second] {
        for text in ["late", "tied first", "tied second"] {
            sm.add_message(id, &Message::user().with_id("duplicate").with_text(text))
                .await
                .unwrap();
        }
    }
    let pool = sm.storage.pool().await.unwrap();
    sqlx::query("UPDATE messages SET created_timestamp = CASE WHEN id % 3 = 1 THEN 20 ELSE 10 END, message_id = CASE WHEN id % 3 = 0 THEN NULL ELSE message_id END")
        .execute(pool).await.unwrap();
    type Raw = (
        i64,
        Option<String>,
        String,
        String,
        String,
        i64,
        Option<String>,
    );
    let query = "SELECT id, message_id, session_id, role, content_json, created_timestamp, metadata_json FROM messages ORDER BY id";
    let before: Vec<Raw> = sqlx::query_as(query).fetch_all(pool).await.unwrap();
    sqlx::query("DROP INDEX idx_messages_session_order")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE messages DROP COLUMN message_order")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE schema_version SET version = 18")
        .execute(pool)
        .await
        .unwrap();
    pool.close().await;
    drop(sm);

    let sm = SessionManager::new(dir.path().into());
    let pool = sm.storage.pool().await.unwrap();
    assert_eq!(
        sqlx::query_as::<_, Raw>(query)
            .fetch_all(pool)
            .await
            .unwrap(),
        before
    );
    for id in [&first, &second] {
        let page = sm.list_stored_messages(id, None, 100).await.unwrap();
        assert_eq!(texts(&page), ["tied first", "tied second", "late"]);
        assert_eq!(orders(&page), [0, 1, 2]);
        let expected = before.iter().filter(|r| &r.2 == id).collect::<Vec<_>>();
        assert_eq!(page.messages[0].reference, expected[1].0.to_string());
        assert_eq!(page.messages[1].reference, expected[2].0.to_string());
        assert_eq!(page.messages[2].reference, expected[0].0.to_string());
    }
}

#[tokio::test]
async fn occurrence_reads_are_scoped_stable_and_invalidated_by_replacement() {
    let dir = TempDir::new().unwrap();
    let sm = SessionManager::new(dir.path().into());
    let id = session(&sm).await;
    let other = session(&sm).await;
    for text in ["first", "second"] {
        sm.add_message(&id, &Message::user().with_id("same").with_text(text))
            .await
            .unwrap();
    }
    let page = sm.list_stored_messages(&id, None, 100).await.unwrap();
    let refs: Vec<_> = page.messages.iter().map(|m| m.reference.clone()).collect();
    assert_ne!(refs[0], refs[1]);
    for (reference, expected) in refs.iter().zip(["first", "second"]) {
        let read = sm.read_stored_message(&id, reference).await.unwrap();
        assert_eq!(read.message.as_concat_text(), expected);
        assert!(matches!(
            failure(sm.read_stored_message(&other, reference).await),
            StoredContextError::MessageNotFound
        ));
    }
    for reference in ["0", "-1", "same", "9223372036854775808"] {
        assert!(matches!(
            failure(sm.read_stored_message(&id, reference).await),
            StoredContextError::InvalidReference
        ));
    }
    assert!(matches!(
        failure(sm.list_stored_messages("absent", None, 1).await),
        StoredContextError::SessionNotFound
    ));
    sm.add_message(&id, &Message::assistant().with_text("tail"))
        .await
        .unwrap();
    sm.storage.pool().await.unwrap().close().await;
    drop(sm);
    let sm = SessionManager::new(dir.path().into());
    let read = sm.read_stored_message(&id, &refs[1]).await.unwrap();
    assert_eq!(read.message.as_concat_text(), "second");
    sm.replace_conversation(
        &id,
        &Conversation::new_unvalidated(vec![Message::user()
            .with_id("same")
            .with_text("replacement")]),
    )
    .await
    .unwrap();
    assert!(matches!(
        failure(sm.read_stored_message(&id, &refs[0]).await),
        StoredContextError::MessageNotFound
    ));
    assert!(matches!(
        failure(sm.list_stored_messages(&id, Some(&refs[0]), 1).await),
        StoredContextError::MessageNotFound
    ));
}

#[tokio::test]
async fn pagination_uses_order_and_decodes_only_the_returned_rows() {
    let dir = TempDir::new().unwrap();
    let sm = SessionManager::new(dir.path().into());
    let id = session(&sm).await;
    let empty = sm.list_stored_messages(&id, None, 2).await.unwrap();
    assert!(empty.messages.is_empty() && empty.next_cursor.is_none());
    for text in ["first", "second", "third", "fourth"] {
        sm.add_message(&id, &Message::user().with_text(text))
            .await
            .unwrap();
    }
    let initial = sm.list_stored_messages(&id, None, 100).await.unwrap();
    let references: Vec<_> = initial
        .messages
        .iter()
        .map(|m| m.reference.clone())
        .collect();
    let pool = sm.storage.pool().await.unwrap();
    for (reference, order) in references.iter().zip([20, 10, 20, 40]) {
        sqlx::query("UPDATE messages SET message_order = ? WHERE id = ?")
            .bind(order)
            .bind(reference)
            .execute(pool)
            .await
            .unwrap();
    }
    let private_body = "private-corrupt-stored-content";
    sqlx::query("UPDATE messages SET content_json = ? WHERE id = ?")
        .bind(serde_json::to_string(private_body).unwrap())
        .bind(&references[2])
        .execute(pool)
        .await
        .unwrap();
    let page = sm.list_stored_messages(&id, None, 2).await.unwrap();
    assert_eq!(texts(&page), ["second", "first"]);
    assert_eq!(page.next_cursor.as_ref(), Some(&references[0]));
    assert!(sm
        .list_stored_messages(&id, page.next_cursor.as_deref(), 2)
        .await
        .is_err());
    let error = sm
        .read_stored_message(&id, &references[2])
        .await
        .unwrap_err();
    assert!(error.downcast_ref::<StoredContextError>().is_none());
    assert!(error.downcast_ref::<serde_json::Error>().is_some());
    assert!(error
        .to_string()
        .contains(&format!("occurrence {}", references[2])));
    assert!(!error.to_string().contains(private_body));
    let tail = sm
        .list_stored_messages(&id, Some(&references[2]), 2)
        .await
        .unwrap();
    assert_eq!(texts(&tail), ["fourth"]);
    assert!(tail.next_cursor.is_none());
    assert!(sm
        .list_stored_messages(&id, Some(&references[3]), 2)
        .await
        .unwrap()
        .messages
        .is_empty());
    for limit in [0, 101] {
        assert!(matches!(
            failure(sm.list_stored_messages(&id, None, limit).await),
            StoredContextError::InvalidLimit
        ));
    }
    sqlx::query("UPDATE messages SET metadata_json = CASE WHEN id = ? THEN NULL ELSE 'invalid' END WHERE session_id = ?")
        .bind(&references[0]).bind(&id).execute(pool).await.unwrap();
    for reference in &references[..2] {
        let read = sm.read_stored_message(&id, reference).await.unwrap();
        assert_eq!(read.message.metadata, MessageMetadata::default());
    }
    sqlx::query("UPDATE messages SET role = 'unsupported' WHERE id = ?")
        .bind(&references[2])
        .execute(pool)
        .await
        .unwrap();
    let error = sm
        .read_stored_message(&id, &references[2])
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains(&format!("occurrence {}", references[2])));
    assert!(!error.to_string().contains(private_body));
    let conversation = sm
        .get_session(&id, true)
        .await
        .unwrap()
        .conversation
        .unwrap();
    assert_eq!(
        conversation
            .messages()
            .iter()
            .map(Message::as_concat_text)
            .collect::<Vec<_>>(),
        ["second", "first", "fourth"]
    );
    let other = session(&sm).await;
    assert!(matches!(
        failure(
            sm.list_stored_messages(&other, Some(&references[0]), 1)
                .await
        ),
        StoredContextError::MessageNotFound
    ));
    sqlx::query("DELETE FROM messages WHERE id = ?")
        .bind(&references[0])
        .execute(pool)
        .await
        .unwrap();
    assert!(matches!(
        failure(sm.list_stored_messages(&id, Some(&references[0]), 1).await),
        StoredContextError::MessageNotFound
    ));
}

#[tokio::test]
async fn instructions_are_narrow_stored_values_with_ordered_extras() {
    let dir = TempDir::new().unwrap();
    let sm = SessionManager::new(dir.path().into());
    let id = session(&sm).await;
    let initial = sm.read_stored_instructions(&id).await.unwrap();
    assert!(initial.system_prompt_override.is_none() && initial.system_prompt_extras.is_empty());
    let pool = sm.storage.pool().await.unwrap();
    sqlx::query("UPDATE sessions SET system_prompt_override = ?, system_prompt_extras_json = ?, created_at = 'invalid' WHERE id = ?")
        .bind(" exact\ntext ").bind(r#"{"z":"last alphabetically","a":"first alphabetically"}"#)
        .bind(&id).execute(pool).await.unwrap();
    let instructions = sm.read_stored_instructions(&id).await.unwrap();
    assert_eq!(
        instructions.system_prompt_override.as_deref(),
        Some(" exact\ntext ")
    );
    assert_eq!(
        instructions
            .system_prompt_extras
            .into_iter()
            .collect::<Vec<_>>(),
        [
            ("z".into(), "last alphabetically".into()),
            ("a".into(), "first alphabetically".into())
        ]
    );
    assert!(sm.get_session(&id, false).await.is_err());
    sqlx::query("UPDATE sessions SET system_prompt_extras_json = 'invalid' WHERE id = ?")
        .bind(&id)
        .execute(pool)
        .await
        .unwrap();
    assert!(sm.read_stored_instructions(&id).await.is_err());
    assert!(matches!(
        failure(sm.read_stored_instructions("absent").await),
        StoredContextError::SessionNotFound
    ));
}

#[tokio::test]
async fn replacement_and_compaction_preserve_vector_and_tail_order() {
    let dir = TempDir::new().unwrap();
    let sm = SessionManager::new(dir.path().into());
    let id = session(&sm).await;
    let mut first = Message::user().with_id("first").with_text("first");
    first.created = 200;
    let mut second = Message::assistant().with_id("second").with_text("second");
    second.created = 100;
    sm.replace_conversation(
        &id,
        &Conversation::new_unvalidated(vec![first.clone(), second.clone()]),
    )
    .await
    .unwrap();
    let original = sm.list_stored_messages(&id, None, 100).await.unwrap();
    assert_eq!(texts(&original), ["first", "second"]);
    assert_eq!(orders(&original), [0, 1]);
    first.metadata.agent_visible = false;
    let mut summary = Message::assistant().with_id("summary").with_text("summary");
    summary.created = 1;
    sm.save_compacted_conversation(
        &id,
        &Conversation::new_unvalidated(vec![first, second, summary]),
    )
    .await
    .unwrap();
    let compacted = sm.list_stored_messages(&id, None, 100).await.unwrap();
    assert_eq!(texts(&compacted), ["first", "second", "summary"]);
    assert_eq!(
        compacted.messages[0].reference,
        original.messages[0].reference
    );
    assert!(!compacted.messages[0].message.metadata.agent_visible);
    assert_eq!(orders(&compacted), [0, 1, 2]);
    let mut held = Message::user().with_text("held append");
    held.created = 0;
    sm.add_message(&id, &held).await.unwrap();
    let appended = sm.list_stored_messages(&id, None, 100).await.unwrap();
    assert_eq!(appended.messages[3].order, 3);
    assert_eq!(appended.messages[3].message.created, 200);
    assert_eq!(
        texts(&appended),
        ["first", "second", "summary", "held append"]
    );
    sm.truncate_conversation(&id, 150).await.unwrap();
    let truncated = sm.list_stored_messages(&id, None, 100).await.unwrap();
    assert_eq!(texts(&truncated), ["second", "summary"]);
}
