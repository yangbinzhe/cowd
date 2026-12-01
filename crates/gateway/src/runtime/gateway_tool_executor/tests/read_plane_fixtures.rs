#[tokio::test]
async fn read_plane_fixtures_cover_utf8_json_gzip_binary_typed_and_actors() {
    use base64::Engine;
    use sha2::{Digest, Sha256};
    let services = runtime::RuntimeServices::in_memory().unwrap();
    let registry = GatewayToolRegistry::builtin().with_runtime_tools(crate::runtime_bootstrap::runtime_capability_tool_definitions()).unwrap();
    let executor = GatewayToolExecutor::new(None, false, registry);
    executor.bind_runtime_services(&services).unwrap();
    fn binding<'a>(session: &'a str, action: &'a str, scopes: &'a [String]) -> RuntimeToolExecutionBinding<'a> {
        RuntimeToolExecutionBinding {
            action_invocation: None, tool_lease: None, action_id: Some(action), call_id: Some(action), session_id: Some(session),
            authorized_scopes: scopes, memory_context: None, reality_context: None, model_lease: None,
            parent_execution: None, parent_execution_attempt: None, execution_decision: None,
            permission_ceiling: harness_contract::policy::PermissionMode::ReadOnly,
        }
    }
    async fn read<'a>(
        executor: &GatewayToolExecutor,
        _artifact: &harness_contract::context::ArtifactRef,
        request: serde_json::Value,
        binding: RuntimeToolExecutionBinding<'a>,
    ) -> serde_json::Value {
        let output = executor.execute_runtime_tool_with_binding("evidence_retrieve", request, binding).await.unwrap();
        serde_json::from_str::<serde_json::Value>(&output).unwrap()
    }
    async fn publish(
        services: &runtime::RuntimeServices,
        media_type: &str,
        bytes: &[u8],
    ) -> harness_contract::context::ArtifactRef {
        services.artifact_store().write_bytes(harness_contract::context::ArtifactWriteDescriptor {
            media_type: media_type.into(), visibility_scope: "session:owner".into(),
            expected_bytes: Some(bytes.len() as u64), original_name: None,
        }, bytes).await.unwrap()
    }

    let utf8 = format!("{}你{}", "a".repeat(1499), "好".repeat(20));
    let utf8_artifact = publish(&services, "text/plain; charset=utf-8", utf8.as_bytes()).await;
    let first = read(&executor, &utf8_artifact, serde_json::json!({"evidence_ref":utf8_artifact.selector,"limit":1}), binding("owner", "read-utf8-1", &[])).await;
    assert_eq!(first["encoding"], "utf8");
    assert_eq!(first["chunks"][0]["content"].as_str().unwrap().len(), 1499);
    assert!(first["next_request"].is_object());
    assert_eq!(first["read_receipt"]["window_sha256"], format!("{:x}", Sha256::digest(first["chunks"][0]["content"].as_str().unwrap().as_bytes())));
    let second = read(&executor, &utf8_artifact, first["next_request"].clone(), binding("owner", "read-utf8-2", &[])).await;
    assert!(second["chunks"].as_array().unwrap().iter().any(|chunk| chunk["content"].as_str().unwrap().contains("你")));
    assert!(second["read_receipt"]["reused_acquisition_ref"].is_null());
    let repeated = read(&executor, &utf8_artifact, serde_json::json!({"evidence_ref":utf8_artifact.selector,"limit":1}), binding("owner", "read-utf8-3", &[])).await;
    assert_eq!(repeated["read_receipt"]["receipt_ref"], "tool://read-utf8-3");
    assert_eq!(repeated["read_receipt"]["reused_acquisition_ref"], "tool://read-utf8-1");
    assert_eq!(repeated["read_receipt"]["range_end"].as_u64(), Some(1499));
    assert_eq!(repeated["next_request"], first["next_request"]);
    assert_eq!(repeated["chunks"], first["chunks"]);
    let mut restored = String::new();
    for page in [&first, &second] { for chunk in page["chunks"].as_array().unwrap() { restored.push_str(chunk["content"].as_str().unwrap()); } }
    assert_eq!(restored, utf8);

    let json_text = "{\"ok\":true,\"message\":\"证据\"}";
    let json = publish(&services, "application/json", json_text.as_bytes()).await;
    let json_page = read(&executor, &json, serde_json::json!({"evidence_ref":json.selector}), binding("owner", "read-json", &[])).await;
    assert_eq!(json_page["charset"], "utf-8");
    assert_eq!(json_page["chunks"][0]["content"], json_text);
    assert_eq!(json_page["raw_sha256"], json_page["decoded_sha256"]);
    assert!(json_page["total_chunks"].is_null());

    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(utf8.as_bytes()).unwrap();
    let gzip_bytes = encoder.finish().unwrap();
    let gzip = publish(&services, "text/plain; content-encoding=gzip", &gzip_bytes).await;
    let gzip_first = read(&executor, &gzip, serde_json::json!({"evidence_ref":gzip.selector,"limit":1}), binding("owner", "read-gzip-1", &[])).await;
    assert_eq!(gzip_first["compression"], "gzip");
    assert_ne!(gzip_first["raw_sha256"], gzip_first["decoded_sha256"]);
    assert_eq!(gzip_first["decoded_bytes"], utf8.len() as u64);
    let gzip_second = read(&executor, &gzip, gzip_first["next_request"].clone(), binding("owner", "read-gzip-2", &[])).await;
    assert!(gzip_second["read_receipt"]["reused_acquisition_ref"].is_null());
    let gzip_repeated = read(&executor, &gzip, serde_json::json!({"evidence_ref":gzip.selector,"limit":1}), binding("owner", "read-gzip-3", &[])).await;
    assert_eq!(gzip_repeated["read_receipt"]["reused_acquisition_ref"], "tool://read-gzip-1");

    let binary_bytes = [0u8, 255, 1, 2];
    let binary = publish(&services, "application/octet-stream", &binary_bytes).await;
    let binary_page = read(&executor, &binary, serde_json::json!({"evidence_ref":binary.selector}), binding("owner", "read-binary", &[])).await;
    assert_eq!(binary_page["encoding"], "base64");
    assert_eq!(base64::engine::general_purpose::STANDARD.decode(binary_page["chunks"][0]["content"].as_str().unwrap()).unwrap().as_slice(), &binary_bytes);

    let invalid = publish(&services, "application/json", &[0xff, 0xfe]).await;
    let typed = read(&executor, &invalid, serde_json::json!({"evidence_ref":invalid.selector}), binding("owner", "read-invalid", &[])).await;
    assert_eq!(typed["available"], false);
    assert_eq!(typed["reason"], "reference_not_replayable");

    let review_scopes = vec!["session:owner".to_string()];
    let review_parent = harness_contract::execution_graph::ExecutionParentBinding { execution_id: "review-graph".into(), node_id: "review-node".into() };
    let reviewer = RuntimeToolExecutionBinding {
        parent_execution: Some(&review_parent),
        parent_execution_attempt: Some(1),
        ..binding("owner", "review-read", &review_scopes)
    };
    let review_page = read(&executor, &json, serde_json::json!({"evidence_ref":json.selector}), reviewer).await;
    assert!(review_page["read_receipt"]["reused_acquisition_ref"].is_null());
    assert_eq!(review_page["read_receipt"]["actor"]["owner_id"], "review-graph:review-node");
    let foreign_page = read(&executor, &json, serde_json::json!({"evidence_ref":json.selector}), binding("foreign", "foreign-read", &["session:owner".to_string()])).await;
    assert!(foreign_page["read_receipt"]["reused_acquisition_ref"].is_null());
    assert_eq!(foreign_page["read_receipt"]["actor"]["session_id"], "foreign");
    let denied = read(&executor, &json, serde_json::json!({"evidence_ref":json.selector}), binding("foreign", "denied-read", &[])).await;
    assert_eq!(denied["available"], false);
    assert_eq!(denied["reason"], "not_authorized_scope");
    let direct_binding = RuntimeToolExecutionBinding { action_id: None, call_id: Some("direct-provider-call"), ..binding("owner", "unused-effect", &[]) };
    let direct_page = read(&executor, &json, serde_json::json!({"evidence_ref":json.selector}), direct_binding).await;
    assert_eq!(direct_page["read_receipt"]["receipt_ref"], "tool://direct-provider-call");
    let direct = executor.execute_runtime_tool("evidence_retrieve", serde_json::json!({"evidence_ref":json.selector})).await.unwrap_err();
    assert!(direct.to_string().contains("production_tool_origin_required"));
}
