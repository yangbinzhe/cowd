/// Keep the original owner's complete publication in the same-call transport
/// even if its dedicated stop slot was unavailable, poisoned, or occupied.
fn original_member_stop_error(
    sink: &runtime::ToolProgressSink,
    publication: runtime::tool_host::OriginalStopPublication,
    message: &str,
) -> ToolError {
    let publication = std::sync::Arc::new(publication);
    sink.record_original_stop_publication(std::sync::Arc::clone(&publication));
    ToolError::unknown_with_agent_batch(
        message,
        runtime::PendingAgentBatch::new(
            runtime::PendingAgentBatchValue::OriginalStopPublication(publication)),
    )
}

/// Re-evaluate the root Agentic Program barrier in the same path as the mutation that
/// may have settled it.
///
/// Every Program mutation used to reach the barrier only through a wake - the node's
/// own `after_commit`, a graph-settled observer, or a projection lane - and all three
/// missed the decisive moment in paid runs. One run recorded `wait` at Program revision
/// 38 with two Tasks accepted and one submitted; the final accept landed 23 seconds
/// later; and the next resolver pass was ten minutes after that, one second after the
/// evaluator had cancelled the barrier. A synchronous call here removes the race for the
/// common case; the barrier's own bounded self-rearm remains the backstop.
async fn reconcile_program_barrier(services: &runtime::RuntimeServices, program_id: &str) {
    if let Err(error) = services.resolve_agentic_program_barrier(program_id).await {
        tracing::debug!(program_id, %error, "Program barrier reconcile after mutation failed");
    }
}

/// What the schema-boundary coercion did to one field.
///
/// `truncated` is the part that matters downstream: it says the model's frame
/// was cut off by the provider output ceiling and the trailing incomplete items
/// were dropped. Silently salvaging those would create a new swallowed-work
/// defect - the model would believe it sent three actions while two ran - so
/// the boundary has to report it rather than just repair it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CoercedField {
    pub field: String,
    pub truncated: bool,
    pub salvaged_items: usize,
    /// Items that did not parse and were dropped. Reported so the model can
    /// re-emit exactly what was lost.
    pub dropped_items: usize,
    pub original_len: usize,
}

/// Keep the elements of a quoted array that parse, and count the rest.
///
/// A frame the provider cut off, or a model that dropped a closing brace in the
/// middle, leaves the array unparseable as a whole while its individual entries
/// are still perfectly good JSON. Closing the delimiters does not recover
/// those: `repair_truncated_json` was run against three live frames and refused
/// all three, because the damage is not at the tail. So the salvage walks the
/// array at the top level and keeps what parses.
///
/// Returns `(items, dropped)`. `None` when the text is not an array body at all.
fn salvage_array_elements(text: &str) -> Option<(Vec<serde_json::Value>, usize)> {
    let body = text.trim().strip_prefix('[')?;
    let mut items = Vec::new();
    let mut dropped = 0usize;
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut start = 0usize;
    for (index, character) in body.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
            continue;
        }
        match character {
            '"' => in_string = true,
            '{' | '[' => depth += 1,
            '}' | ']' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                push_salvaged_element(&body[start..index], &mut items, &mut dropped);
                start = index + 1;
            }
            _ => {}
        }
    }
    push_salvaged_element(&body[start..], &mut items, &mut dropped);
    Some((items, dropped))
}

fn push_salvaged_element(
    text: &str,
    items: &mut Vec<serde_json::Value>,
    dropped: &mut usize,
) {
    let candidate = text.trim().trim_end_matches(',').trim();
    if candidate.is_empty() {
        return;
    }
    match serde_json::from_str::<serde_json::Value>(candidate) {
        Ok(value) => items.push(value),
        Err(_) => *dropped += 1,
    }
}

/// Name the structural defect in a quoted field that could not be repaired.
///
/// A refusal that names only the first thing the schema checker tripped on
/// sends the model off to fix the wrong thing. One live frame was refused with
/// "send an array, not a JSON-encoded string" when the model *had* sent an array,
/// quoted; the real defect was that its entries repeated the `input` key and
/// carried no `tool` at all, so the model spent its one repair attempt making
/// the same frame again. This reads the bytes the model sent and says what is
/// actually wrong with the shape.
///
/// No content is inferred and no field is invented: the only claim is about the
/// shape the model used, which is exactly what it has to change.
fn unrepairable_field_hint(value: &serde_json::Value) -> Option<String> {
    let object = value.as_object()?;
    for (field, field_value) in object {
        let serde_json::Value::String(text) = field_value else {
            continue;
        };
        let trimmed = text.trim();
        if !trimmed.starts_with('[') {
            continue;
        }
        let has_tool = trimmed.contains("\"tool\"");
        let has_input = trimmed.contains("\"input\"");
        if has_input && !has_tool {
            return Some(format!(
                "the entries inside `{field}` carry `input` but no `tool`; each entry must be \
                 {{\"tool\": \"<action>\", \"input\": {{...}}}} with one action per entry, not \
                 several `input` keys inside one object"
            ));
        }
        if !has_tool && !has_input {
            return Some(format!(
                "the entries inside `{field}` are not action objects; each entry must be \
                 {{\"tool\": \"<action>\", \"input\": {{...}}}}"
            ));
        }
    }
    None
}

impl GatewayToolExecutor {
    /// What the schema-boundary coercion did to one field.
    ///
    /// `truncated` is the part that matters downstream: it says the model's
    /// frame was cut off by the provider output ceiling and the trailing
    /// incomplete items were dropped. Silently salvaging those would create a
    /// new swallowed-work defect - the model would believe it sent three
    /// actions while two ran - so the boundary has to report it rather than
    /// just repair it.
    /// Absorb a text-protocol corruption at the schema-aware boundary: a weak
    /// model on the DSML path frequently declares a structured parameter as
    /// `string="true"`, so an array/object field arrives as a JSON-encoded
    /// string. When the tool's input schema types that field as array/object
    /// and the string parses as that exact JSON type, coerce it and let the
    /// normal contract validation proceed. A field the schema types as string
    /// is never coerced, so legitimate JSON text in a string field stays
    /// untouched. One level only; nested shapes belong to the frame-repair
    /// lane. Returns the repaired field names for observability.
    fn coerce_string_typed_structured_fields(
        &self,
        tool_name: &str,
        value: &mut serde_json::Value,
    ) -> Vec<CoercedField> {
        let lease = self.tool_host.pin_snapshot();
        self.coerce_string_typed_structured_fields_with_lease(tool_name, value, &lease)
    }

    fn coerce_string_typed_structured_fields_with_lease(
        &self,
        tool_name: &str,
        value: &mut serde_json::Value,
        lease: &tools::ToolHostLease,
    ) -> Vec<CoercedField> {
        let Some(object) = value.as_object_mut() else {
            return Vec::new();
        };
        let Some(definition) = lease
            .snapshot()
            .catalog
            .definitions(None)
            .into_iter()
            .find(|definition| definition.name == tool_name)
        else {
            return Vec::new();
        };
        // A tagged enum declares its property set per variant and puts nothing
        // at the top level, so starting from the top level alone answers `[]`
        // for exactly the tools whose input is hardest to construct: one live
        // run was refused `invalid type: string "0", expected usize` for
        // `artifact_publish.block_index` while this function returned before it
        // ever looked at a variant. Start empty and merge the union.
        let mut properties = definition
            .input_schema
            .get("properties")
            .and_then(serde_json::Value::as_object)
            .cloned()
            .unwrap_or_default();
        for variant in definition
            .input_schema
            .get("oneOf")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(variant_properties) = variant
                .get("properties")
                .and_then(serde_json::Value::as_object)
            {
                for (field, schema) in variant_properties {
                    properties
                        .entry(field.clone())
                        .or_insert_with(|| schema.clone());
                }
            }
        }
        let mut repaired = Vec::new();
        // `tool_orchestrate` embeds each call's own input one level down. The
        // string-typed repair above only sees top-level fields, so a step whose
        // call passed `"1"` where the tool schema wants `usize` failed inside
        // the orchestrator (run99: `tool_orchestrate step \`sizes\` (batch) failed:
        // invalid type: string "1", expected usize`). Repair every embedded call
        // input with its own tool's schema, recursively.
        if tool_name == "tool_orchestrate" {
            if let Some(steps) = object.get_mut("steps").and_then(|steps| steps.as_array_mut()) {
                for step in steps.iter_mut() {
                    let Some(step) = step.as_object_mut() else { continue };
                    let op = step
                        .get("op")
                        .and_then(|op| op.as_str())
                        .unwrap_or_default()
                        .to_string();
                    match op.as_str() {
                        "batch" => {
                            if let Some(calls) = step.get_mut("calls").and_then(|calls| calls.as_array_mut()) {
                                for call in calls.iter_mut() {
                                    let Some(call) = call.as_object_mut() else { continue };
                                    let Some(tool) = call
                                        .get("tool")
                                        .and_then(|tool| tool.as_str())
                                        .map(str::to_string)
                                    else { continue };
                                    if let Some(input) = call.get_mut("input") {
                                        repaired.extend(
                                            self.coerce_string_typed_structured_fields_with_lease(&tool, input, lease),
                                        );
                                    }
                                }
                            }
                        }
                        "call" | "map" | "when" => {
                            let Some(tool) = step
                                .get("tool")
                                .and_then(|tool| tool.as_str())
                                .map(str::to_string)
                            else { continue };
                            if let Some(input) = step.get_mut("input") {
                                repaired.extend(
                                    self.coerce_string_typed_structured_fields_with_lease(&tool, input, lease),
                                );
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        for (field, schema) in &properties {
            // The derived schema answers with a `$ref` into the definitions, so
            // the node as written carries no type and no members. A repair that
            // reads it as written never fires on the fields that need it.
            let schema = harness_contract::tool_input_contract::resolve_schema_node(
                &definition.input_schema,
                schema,
            );
            let expected = schema.get("type").and_then(serde_json::Value::as_str);
            // A literal that differs from a legal member only in case is the
            // same shape the contract closed the field to, spelled differently.
            // The schema is the authority on the member, so put the spelling
            // back instead of refusing the call for a letter.
            if let Some(serde_json::Value::String(text)) = object.get(field) {
                if let Some(legal) =
                    harness_contract::tool_input_contract::normalize_schema_literal(
                        schema,
                        &serde_json::Value::String(text.clone()),
                    )
                {
                    let original_len = text.chars().count();
                    object.insert(field.clone(), legal);
                    repaired.push(CoercedField {
                        field: field.clone(),
                        truncated: false,
                        salvaged_items: 0,
                        dropped_items: 0,
                        original_len,
                    });
                    continue;
                }
            }
            // A number quoted as a string is the same one-shot corruption as a
            // container quoted as a string. The schema is the authority on what
            // the field wants, so coerce rather than making the model guess the
            // JSON type.
            if matches!(expected, Some("integer") | Some("number")) {
                let Some(serde_json::Value::String(text)) = object.get(field) else {
                    continue;
                };
                let trimmed = text.trim();
                let parsed = trimmed
                    .parse::<u64>()
                    .ok()
                    .map(serde_json::Value::from)
                    .or_else(|| trimmed.parse::<f64>().ok().map(serde_json::Value::from));
                if let Some(parsed) = parsed {
                    let original_len = text.chars().count();
                    object.insert(field.clone(), parsed);
                    repaired.push(CoercedField {
                        field: field.clone(),
                        truncated: false,
                        salvaged_items: 0,
                        dropped_items: 0,
                        original_len,
                    });
                }
                continue;
            }
            if !matches!(expected, Some("array") | Some("object")) {
                continue;
            }
            let Some(serde_json::Value::String(text)) = object.get(field) else {
                continue;
            };
            let trimmed = text.trim();
            if trimmed.is_empty() {
                continue;
            }
            // A quoted string that does not parse is usually not a model
            // mistake at all: the provider cut the frame off mid-value. One
            // live run wrote three actions, had two of them cut away, and
            // Runtime threw all three out with "value has the wrong JSON
            // type" - which told the model nothing it could act on. Salvage
            // the complete prefix and report that a tail was dropped.
            let (parsed, truncated, dropped_items) =
                match serde_json::from_str::<serde_json::Value>(trimmed) {
                    Ok(parsed) => (parsed, false, 0),
                    Err(_) => match salvage_array_elements(trimmed) {
                        Some((items, dropped)) if !items.is_empty() => {
                            (serde_json::Value::Array(items), true, dropped)
                        }
                        // An object field keeps the delimiter-closing repair:
                        // its damage really is a cut-off tail.
                        _ => match provider::repair_truncated_json(trimmed) {
                            Some(salvaged) => (salvaged, true, 0),
                            None => continue,
                        },
                    },
            };
            let original_len = text.chars().count();
            let shape_matches = matches!(
                (&parsed, expected),
                (serde_json::Value::Array(_), Some("array"))
                    | (serde_json::Value::Object(_), Some("object"))
            );
            if shape_matches {
                let salvaged_items = parsed.as_array().map_or(0, Vec::len);
                object.insert(field.clone(), parsed);
                repaired.push(CoercedField {
                    field: field.clone(),
                    truncated,
                    salvaged_items,
                    dropped_items,
                    original_len,
                });
            }
        }
        repaired
    }

    /// The field names a coercion touched, for logs and assertions that only
    /// care which fields moved.
    pub(crate) fn coerced_field_names(coerced: &[CoercedField]) -> Vec<String> {
        coerced
            .iter()
            .map(|coerced| coerced.field.clone())
            .collect()
    }

    /// The path the schema validator wrote into its refusal.
    ///
    /// The validator names the path it was at (`$.deliverable`), so the refusal
    /// can show the legal form of that path instead of the whole call.
    fn violated_path(error: &str) -> Option<&str> {
        let head = error.split_once(':').map(|(head, _)| head.trim())?;
        if head.starts_with('$') {
            return Some(head);
        }
        // The bound pinned-schema validator prefixes the pointer: `tool `X` input
        // violates its pinned schema: $.deliverable: value does not satisfy …`.
        // Reading only the text before the first colon lost that pointer, and the
        // way_out fell back to the whole-call example - for a `$.deliverable`
        // violation that showed `{"task_ref":"<task_ref>"}`, a call with no
        // deliverable at all (live_one_team_execution on 0.10.49). Runtime's own
        // defect signature reads the pointer after the same prefix.
        let rest = error.split_once("pinned schema: ")?.1.trim_start();
        let pointer = rest.split_once(':').map(|(pointer, _)| pointer.trim()).unwrap_or(rest.trim());
        pointer.starts_with('$').then_some(pointer)
    }

    /// The field a violated path names.
    ///
    /// The path is written as `$.evidence_refs` or `$.entries[0].input`; the
    /// field is its last named segment, so the sibling hint can name the
    /// family the field belongs to.
    fn violated_field(path: &str) -> Option<String> {
        let last = path.rsplit('.').next()?;
        let name: String = last
            .chars()
            .take_while(|character| character.is_alphanumeric() || *character == '_')
            .collect();
        (!name.is_empty()).then_some(name)
    }

    fn input_contract_error(&self, tool_name: &str, error: impl std::fmt::Display) -> ToolError {
        let lease = self.tool_host.pin_snapshot();
        self.input_contract_error_with_lease(tool_name, error, &lease, None)
    }

    fn input_contract_error_with_lease(
        &self,
        tool_name: &str,
        error: impl std::fmt::Display,
        lease: &tools::ToolHostLease,
        schema_reason: Option<&str>,
    ) -> ToolError {
        let definition = lease
            .snapshot()
            .catalog
            .definitions(None)
            .into_iter()
            .find(|definition| definition.name == tool_name);
        // A tagged schema declares its property set per variant, so reading the
        // top level answers `[]` for exactly the tools whose input is hardest to
        // construct. One live run was told seventeen times that a field was
        // missing and never once what it could send, and answered with eleven
        // invented shapes. The union across variants is the honest answer.
        let allowed_fields = definition
            .as_ref()
            .map(|definition| {
                harness_contract::tool_input_contract::admissible_field_names(
                    &definition.input_schema,
                )
            })
            .unwrap_or_default();
        let schema_hash = lease
            .catalog_receipt()
            .descriptors
            .into_iter()
            .find(|descriptor| descriptor.canonical_id == tool_name)
            .map(|descriptor| descriptor.schema_hash);
        // A refusal that names the defect but shows no correct shape leaves the
        // model to synthesize one, which is the thing it cannot reliably do:
        // one live run was told "each entry must be {tool, input}" and sent the
        // same malformed frame again. codex and opencode both put a complete
        // literal example in the contract; this puts the same example in the
        // refusal, so the repair attempt has something to copy.
        //
        // The shape shown is the shape of the field that was violated, not the
        // shape of the whole call: a whole-call example never carries an
        // optional or a chosen field, so it taught the model to send the same
        // call again while naming the wrong thing. The whole call stays as
        // background.
        let error_text = error.to_string();
        let violated_path = Self::violated_path(&error_text);
        // The bounce is the model's one retry, so it says which legal name
        // belongs where: a model that moved a name from a sibling tool is told
        // the sibling's name and where it is legal.
        let violated_field = violated_path.as_deref().and_then(Self::violated_field);
        let sibling_hint = violated_field
            .as_deref()
            .and_then(harness_contract::reference_vocab::sibling_vocab_hint);
        let message = match definition.as_ref() {
            Some(definition) => {
                let path_form = violated_path.as_deref().and_then(|path| {
                    harness_contract::tool_input_contract::example_for_path(
                        &definition.input_schema,
                        path,
                    )
                });
                match path_form {
                    Some(form) => format!(
                        "{error}. Send it shaped like this: {}",
                        serde_json::to_string(&form).unwrap_or_else(|_| form.to_string())
                    ),
                    None => match harness_contract::tool_input_contract::input_example(
                        &definition.input_schema,
                    ) {
                        Some(example) => {
                            // A degraded example is not an instance; showing it
                            // as one would hand the model something to copy that
                            // the schema refuses.
                            match harness_contract::tool_input_contract::degraded_example(
                                &example,
                            ) {
                                Some(degraded) => format!(
                                    "{error}. {}",
                                    harness_contract::tool_input_contract::degraded_example_text(
                                        &degraded
                                    )
                                ),
                                None => format!(
                                    "{error}. Send it shaped like this: {}",
                                    serde_json::to_string(&example).unwrap_or_else(|_| {
                                        example.to_string()
                                    })
                                ),
                            }
                        }
                        None => error.to_string(),
                    },
                }
            }
            None => error.to_string(),
        };
        let message = match sibling_hint {
            Some(hint) => format!("{message}. sibling_vocab_hint: {hint}"),
            None => message,
        };
        let correction = schema_reason.and_then(|reason| {
            definition.as_ref().and_then(|definition| {
                harness_contract::tool_input_contract::input_shape_correction(
                    tool_name, reason, &definition.input_schema,
                )
            })
        });
        let mut message = correction.map_or(message.clone(), |hint| format!("{message}. {hint}"));
        if tool_name == "tool_orchestrate" && correction.is_some() {
            let example = serde_json::json!({"steps":[{"id":"read","op":"call","tool":"read_file",
                "input":{"path":"<workspace path>"}}],"return":"$read"});
            if lease.validate_input(tool_name, &example).is_ok() {
                message.push_str(&format!(". Schema-valid structural example (replace the path with a real workspace path): {example}"));
            }
        }
        ToolError::from_failure(
            harness_contract::tool::ToolExecutionFailure::input_contract(
                tool_name,
                message,
                schema_hash,
                allowed_fields,
            ),
        )
    }

    #[cfg(test)]
    pub(crate) fn new(
        allowed_tools: Option<AllowedToolSet>,
        emit_output: bool,
        tool_registry: GatewayToolRegistry,
    ) -> Self {
        let workspace_root =
            std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."));
        let tool_host = Arc::new(
            ToolHost::new(
                "gateway",
                workspace_root,
                ToolHostSnapshot::new(
                    Arc::new(tool_registry),
                    Arc::new(tools::lsp_client::LspRegistry::new()),
                    None,
                ),
            )
            .with_authorization_lease_verifier(Arc::new(
                runtime::AuthorizationNegotiator::verify_lease_signature,
            )),
        );
        Self {
            emit_output,
            allowed_tools,
            tool_host,
            runtime_session_id: None,
            runtime_memory_context: None,
            runtime_model_lease: None,
            runtime_permission_ceiling: harness_contract::policy::PermissionMode::WorkspaceWrite,
            runtime_execution_decision: Arc::new(Mutex::new(None)),
            runtime_services: Arc::new(OnceLock::new()),
        }
    }

    pub(crate) fn from_tool_host(
        allowed_tools: Option<AllowedToolSet>,
        emit_output: bool,
        tool_host: Arc<ToolHost>,
    ) -> Self {
        Self {
            emit_output,
            allowed_tools,
            tool_host,
            runtime_session_id: None,
            runtime_memory_context: None,
            runtime_model_lease: None,
            runtime_permission_ceiling: harness_contract::policy::PermissionMode::WorkspaceWrite,
            runtime_execution_decision: Arc::new(Mutex::new(None)),
            runtime_services: Arc::new(OnceLock::new()),
        }
    }

    #[must_use]
    pub(crate) fn with_runtime_session_id(mut self, session_id: impl Into<String>) -> Self {
        let session_id = session_id.into();
        if !session_id.is_empty() {
            self.runtime_session_id = Some(session_id);
        }
        self
    }

    /// Bind active Memory retrieval to the same exact lease used by passive
    /// context assembly for this ConversationRuntime.
    #[must_use]
    pub(crate) fn with_runtime_memory_context(
        mut self,
        context: memory::MemoryTurnContext,
    ) -> Self {
        self.runtime_memory_context = Some(context);
        self
    }

    /// Bind orchestration spawned from this conversation to the exact model
    /// selected for the parent runtime. Agent graphs may not silently fall
    /// back to a fictional `default` model lease.
    #[must_use]
    pub(crate) fn with_runtime_model_lease(mut self, model: impl Into<String>) -> Self {
        let model = model.into();
        if !model.trim().is_empty() {
            self.runtime_model_lease = Some(model);
        }
        self
    }

    #[must_use]
    pub(crate) fn with_runtime_permission_ceiling(
        mut self,
        permission_ceiling: harness_contract::policy::PermissionMode,
    ) -> Self {
        self.runtime_permission_ceiling = permission_ceiling;
        self
    }

    pub(crate) fn bind_runtime_services(
        &self,
        services: &Arc<runtime::RuntimeServices>,
    ) -> Result<(), String> {
        self.runtime_services
            .set(Arc::downgrade(services))
            .map_err(|_| "runtime services already bound to gateway tool executor".to_string())
    }

    fn upgrade_runtime_services(&self) -> Option<Arc<runtime::RuntimeServices>> {
        self.runtime_services.get().and_then(Weak::upgrade)
    }

    #[cfg(test)]
    pub(crate) async fn execute(&self, tool_name: &str, input: &str) -> Result<String, ToolError> {
        <Self as ToolExecutor>::execute_output(self, tool_name, input)
            .await
            .map(|output| output.model_text().to_string())
    }

    #[cfg(test)]
    pub(crate) async fn execute_authorized(
        &self,
        authorization: &harness_contract::tool::ToolExecutionAuthorization,
        tool_name: &str,
        input: &str,
    ) -> Result<String, ToolError> {
        <Self as ToolExecutor>::execute_authorized_output(self, authorization, tool_name, input)
            .await
            .map(|output| output.model_text().to_string())
    }

    fn execute_search_tool(&self, value: serde_json::Value) -> Result<String, ToolError> {
        let input: ToolSearchRequest = serde_json::from_value(value)
            .map_err(|error| self.input_contract_error("tool_search", error))?;
        let mcp_health = self
            .tool_host
            .pin_snapshot()
            .snapshot()
            .mcp
            .as_ref()
            .and_then(|service| service.health().ok());
        let pending_mcp_servers = mcp_health
            .as_ref()
            .and_then(|health| health.get("pending_servers"))
            .and_then(serde_json::Value::as_array)
            .map(|servers| {
                servers
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|servers| !servers.is_empty());
        let mcp_degraded = mcp_health
            .as_ref()
            .and_then(|health| health.get("degraded"))
            .filter(|degraded| !degraded.is_null())
            .cloned();
        let receipt = self
            .tool_host
            .pin_snapshot()
            .search(&input.query, input.max_results.unwrap_or(5));
        let mut value =
            serde_json::to_value(receipt).map_err(|error| ToolError::new(error.to_string()))?;
        if let Some(object) = value.as_object_mut() {
            let matches = object
                .get("activation_candidates")
                .cloned()
                .unwrap_or_else(|| serde_json::json!([]));
            let matches_count = matches.as_array().map(|items| items.len()).unwrap_or(0);
            object.insert("matches".to_string(), matches);
            object.insert(
                "pending_mcp_servers".to_string(),
                pending_mcp_servers.map_or(serde_json::Value::Null, |servers| {
                    serde_json::json!(servers)
                }),
            );
            object.insert(
                "mcp_degraded".to_string(),
                mcp_degraded.unwrap_or(serde_json::Value::Null),
            );
            object.insert(
                "ordering".to_string(),
                serde_json::json!({
                    "strategy": "relevance",
                    "ranked": true,
                    "total_candidates": matches_count,
                    "note": "descriptors and activation_candidates are returned in descending relevance; model selection should prefer the first candidates.",
                }),
            );
        }
        serde_json::to_string_pretty(&value).map_err(|error| ToolError::new(error.to_string()))
    }

    async fn execute_runtime_tool(
        &self,
        tool_name: &str,
        value: serde_json::Value,
    ) -> Result<String, ToolError> {
        self.execute_runtime_tool_with_binding(
            tool_name,
            value,
            RuntimeToolExecutionBinding { action_invocation: None,
                tool_lease: None,
                action_id: None,
                session_id: self.runtime_session_id.as_deref(),
                authorized_scopes: &[],
                memory_context: self.runtime_memory_context.as_ref(),
                reality_context: None,
                model_lease: self.runtime_model_lease.as_deref(),
                parent_execution: None,
                parent_execution_attempt: None,
                execution_decision: None,
                permission_ceiling: self.runtime_permission_ceiling,
            },
        )
        .await
    }

    /// Apply several Agent actions in one provider round.
    ///
    /// Each entry is re-dispatched through `execute_runtime_tool_with_binding`,
    /// so validation, authorization, the durable commit and the physical
    /// follow-up dispatch are exactly the path a direct call takes: the batch
    /// can never grant a permission a direct call would be denied.
    /// Chapter 78: whether a recorded owner-stop terminal may be re-derived as
    /// a fresh batch instead of refusing every member.
    ///
    /// Only admissible when nothing was committed, the stop is an owner-stop
    /// (not a policy or validation refusal), the boundary is the first member
    /// and the caller proved the actions are byte-identical to the manifest.
    /// The runtime still refuses in every other case: a partially committed
    /// batch must replay, never re-derive.
    pub(super) fn derived_batch_is_admissible(
        reason_kind: &str,
        boundary_index: usize,
        committed_members: usize,
        actions_unchanged: bool,
    ) -> bool {
        matches!(reason_kind, "original_owner_stopped" | "cancelled")
            && boundary_index == 0
            && committed_members == 0
            && actions_unchanged
    }

    pub(super) async fn execute_agent_action_batch(
        &self,
        mut value: serde_json::Value,
        binding: RuntimeToolExecutionBinding<'_>,
        original: &runtime::RuntimeToolExecutionRequest,
    ) -> Result<String, ToolError> {
        const MAX_ACTIONS: usize = 25;
        let actions = value
            .as_object_mut()
            .and_then(|object| object.remove("actions"))
            .and_then(|actions| actions.as_array().cloned())
            .filter(|actions| !actions.is_empty())
            .ok_or_else(|| {
                ToolError::new("agent_action_batch requires a non-empty `actions` array")
            })?;
        if actions.len() > MAX_ACTIONS {
            return Err(ToolError::new(format!(
                "agent_action_batch accepts at most {MAX_ACTIONS} actions per call; this call has {}",
                actions.len()
            )));
        }
        let parent_action_id = binding
            .action_id
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                ToolError::new("agent_action_batch requires a durable Runtime invocation id")
            })?
            .to_string();
        // Reuse an existing same-call terminal before considering any prefix
        // for replay. Runtime still authenticates and closes the boundary.
        original.tool_progress.reconcile_original_member_stop();
        let publications = original.tool_progress.original_stop_publications();
        if let [publication] = publications.as_slice() {
            if let runtime::tool_host::OriginalStopPublication::Recorded(stop) = publication.as_ref() {
                if matches!(stop.reason(), runtime::tool_host::OriginalBatchMemberStopReason::ConfirmedNoncommit(_)) {
                    // chapter 78 step 1: record the exact owner-stop trigger
                    // before any refusal decision, so the derived-batch
                    // condition is verified against real evidence.
                    tracing::warn!(
                        target: "cowd::batch",
                        boundary = stop.coordinate().index(),
                        actions = actions.len(),
                        committed = 0_usize,
                        "cowd::batch::owner_stop=confirmed_noncommit"
                    );
                    let boundary = runtime::PendingAgentBatch::original_terminal_boundary(
                        original.tool_progress.clone(), std::sync::Arc::clone(publication), stop.coordinate().index(), actions.len(),
                    );
                    return match boundary {
                        Ok(boundary) => Err(ToolError::original_terminal_batch(boundary)),
                        Err(_) => Err(ToolError::unknown_with_agent_batch(
                            "original member terminal boundary unresolved",
                            runtime::PendingAgentBatch::new(runtime::PendingAgentBatchValue::OriginalStopPublication(
                                std::sync::Arc::clone(publication))),
                        )),
                    };
                }
            }
        }
        let mut results = Vec::with_capacity(actions.len());
        for (index, entry) in actions.iter().enumerate() {
            let member_result: Result<(String, String), ToolError> = async {
                let owner = original.tool_progress.batch_policy_owner().map_err(|error| {
                    ToolError::unknown(error)
                })?.ok_or_else(|| {
                    ToolError::unknown("batch original member policy owner missing")
                })?;
                match owner.prepare_member_pregrant(original, index).await {
                runtime::tool_host::AgentBatchMemberPregrant::Replay(member) => {
                    entry.get("tool").and_then(serde_json::Value::as_str)
                        .ok_or_else(|| ToolError::unknown("replayed original member tool unavailable"))?;
                    // The original owner already committed this member. Keep that
                    // certified outcome in the same-call sink: a rebuilt request
                    // (new attempt) starts with an empty sink, and settlement
                    // requires one owner outcome per member. Registration is
                    // idempotent per index, so this never duplicates a member.
                    original.tool_progress.record_original_member(index, std::sync::Arc::new(
                        runtime::tool_host::OriginalMemberSubmitOutcome::Committed(member)));
                    Err(ToolError::unknown("original member committed; Host delivery incomplete"))
                }
                runtime::tool_host::AgentBatchMemberPregrant::Terminal(publication) => {
                    // Preserve the original terminal until the outer/node/physical owners close it.
                    Err(ToolError::unknown_with_agent_batch(
                        "original member terminal awaits original closure",
                        runtime::PendingAgentBatch::new(
                            runtime::PendingAgentBatchValue::OriginalStopPublication(publication)),
                    ))
                }
                runtime::tool_host::AgentBatchMemberPregrant::Candidate(candidate) => {
                    let mut candidate = Some(candidate);
                    let result: Result<(String, String), ToolError> = async {
                        let inner_tool = entry.get("tool").and_then(serde_json::Value::as_str)
                            .ok_or_else(|| {
                                ToolError::new(format!("agent_action_batch action[{index}] needs a tool"))
                            })?;
                        let prepared = candidate.as_ref().ok_or_else(|| {
                            ToolError::unknown("original candidate missing")
                        })?;
                        if !is_agent_action_tool(inner_tool) || prepared.tool() != inner_tool || prepared.index() != index {
                            return Err(ToolError::new("original member tool or index mismatch"));
                        }
                        let inner_input = prepared.normalized_member_input().clone();
                        let member_ceiling = prepared.member_permission_ceiling()
                            .map_err(|error| {
                                ToolError::unknown(error.to_string())
                            })?;
                        let action_id = format!("{parent_action_id}:{index}");
                        let mut inner_binding = binding.for_batch_action(action_id.as_str());
                        inner_binding.permission_ceiling = member_ceiling;
                        let receipt = Box::pin(self.execute_runtime_tool_with_member(
                            inner_tool, inner_input, inner_binding, Some(&mut candidate),
                            Some((&original.tool_progress, index)),
                        )).await?;
                        Ok((inner_tool.to_string(), receipt))
                    }.await;
                    match (result, candidate) {
                        (Err(error), Some(candidate)) => {
                            let publication = candidate.stop_before_outcome_unknown(error.to_string());
                            Err(original_member_stop_error(
                                &original.tool_progress, publication,
                                "original member stopped before a checked outcome",
                            ))
                        }
                        (result, _) => result,
                    }
                }
                runtime::tool_host::AgentBatchMemberPregrant::Unknown { failure: _, stop } => {
                    match stop {
                        Some(publication) => Err(original_member_stop_error(
                            &original.tool_progress, publication, "original member pregrant unresolved",
                        )),
                        None => Err(ToolError::unknown("original member pregrant unresolved without authenticated stop")),
                    }
                }
                }
            }.await;
            match member_result {
                Ok((tool, receipt)) => results.push(serde_json::json!({
                    "tool": tool,
                    "receipt": serde_json::from_str::<serde_json::Value>(&receipt)
                        .unwrap_or(serde_json::Value::String(receipt)),
                })),
                Err(error) => {
                    // The original owner carries this terminal separately from
                    // delivery; never turn another failure into a noncommit.
                    if let Some(runtime::PendingAgentBatchValue::OriginalStopPublication(publication)) =
                        error.pending_agent_batch().map(|pending| pending.value())
                    {
                        if matches!(publication.as_ref(), runtime::tool_host::OriginalStopPublication::Recorded(stop)
                            if matches!(stop.reason(), runtime::tool_host::OriginalBatchMemberStopReason::ConfirmedNoncommit(_)))
                        {
                            if let Ok(terminal) = runtime::PendingAgentBatch::original_terminal_boundary(
                                original.tool_progress.clone(), std::sync::Arc::clone(publication), index, actions.len(),
                            ) {
                                return Err(ToolError::original_terminal_batch(terminal));
                            }
                        }
                    }
                    let original_members = original.tool_progress.original_members();
                    if !original_members.is_empty() || original.tool_progress.has_original_member_stop() {
                        let prefix = runtime::PendingAgentBatch::new(
                            runtime::PendingAgentBatchValue::RecordedSink(original.tool_progress.clone()),
                        );
                        let carrier = runtime::PendingAgentBatch::with_cause(
                            prefix, error.pending_agent_batch().cloned(),
                        );
                        // Keep the member's own error in the outer message:
                        // the generic wording alone hides the only
                        // actionable fact the run can report.
                        return Err(ToolError::unknown_with_agent_batch(
                            &batch_member_error_message(
                                &error.to_string(),
                                &original_members.iter().map(|(member_index, _)| *member_index).collect::<Vec<_>>(),
                            ),
                            carrier,
                        ));
                    }
                    return Err(error);
                }
            }
        }
        Ok(serde_json::to_string_pretty(&serde_json::json!({
            "type": "agent_action_batch",
            "count": results.len(),
            "results": results,
        }))
        .unwrap_or_default())
    }

    async fn execute_runtime_tool_with_binding(
        &self,
        tool_name: &str,
        value: serde_json::Value,
        binding: RuntimeToolExecutionBinding<'_>,
    ) -> Result<String, ToolError> {
        self.execute_runtime_tool_with_member(tool_name, value, binding, None, None).await
    }

    async fn execute_runtime_tool_with_member(
        &self, tool_name: &str, mut value: serde_json::Value,
        binding: RuntimeToolExecutionBinding<'_>,
        member: Option<&mut Option<runtime::step_snapshot::OriginalPreparedMemberCapability>>,
        member_results: Option<(&runtime::ToolProgressSink, usize)>,
    ) -> Result<String, ToolError> {
        if member.is_some() && !is_agent_action_tool(tool_name) {
            return Err(ToolError::new("member admission requires an Agent action"));
        }
        let repaired_fields = if binding.tool_lease.is_some() { Vec::new() } else {
            self.coerce_string_typed_structured_fields(tool_name, &mut value)
        };
        if tool_name == "agent_action_batch" {
            return Err(ToolError::unknown("unknown: original batch request/owner unavailable"));
        }
        if matches!(tool_name, "artifact_publish" | "artifact_materialize") {
            return self
                .execute_content_publication(tool_name, value, binding)
                .await;
        }
        if is_agent_action_tool(tool_name) {
            return Box::pin(self.execute_agent_action_tool(tool_name, value, binding, member, member_results)).await;
        }
        if tool_name == "runtime_capabilities" {
            tracing::debug!(
                tool = %tool_name,
                session = ?binding.session_id,
                fallback_ceiling = ?binding.permission_ceiling,
                "runtime control tool binding ceiling"
            );
        }
        if matches!(tool_name, "lark_cli_read" | "lark_cli_write") {
            let input: LarkCliToolRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            let workspace_root = self.tool_host.workspace_root();
            let config = ConfigLoader::default_for(workspace_root)
                .load()
                .map_err(|error| {
                    ToolError::new(format!("load active runtime configuration: {error}"))
                })?;
            let mode = if tool_name == "lark_cli_read" {
                LarkCliToolMode::Read
            } else {
                LarkCliToolMode::Write
            };
            return execute_lark_cli_tool(config.gateway(), input, mode).map_err(ToolError::new);
        }
        if tool_name == "runtime_config_view" {
            let input: RuntimeConfigViewRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            return self.execute_runtime_config_view(input);
        }
        if tool_name == "runtime_resource_capabilities" {
            let input: RuntimeResourceCapabilitiesRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            return self.execute_runtime_resource_capabilities(input);
        }
        if tool_name == "get_context_remaining" {
            let input: ContextRemainingRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            return self
                .execute_get_context_remaining(input, binding.session_id)
                .await;
        }
        if tool_name == "private_note" {
            let input: runtime::working_context::PrivateNoteInput =
                serde_json::from_value(value)
                    .map_err(|error| self.input_contract_error(tool_name, error))?;
            let context = binding.memory_context.ok_or_else(|| {
                ToolError::new("private_note requires the exact Runtime Memory binding")
            })?;
            if binding.session_id != Some(context.session_id.as_str()) {
                return Err(ToolError::new("private note Session binding mismatch"));
            }
            let services = self
                .upgrade_runtime_services()
                .ok_or_else(|| ToolError::new("private note Runtime unavailable"))?;
            let output = services
                .private_note_command(context, binding.action_id.unwrap_or(""), input)
                .await
                .map_err(ToolError::new)?;
            return serde_json::to_string(&output)
                .map_err(|error| ToolError::new(error.to_string()));
        }
        if tool_name == "working_context" {
            let input: runtime::working_context::WorkingContextInput =
                serde_json::from_value(value)
                    .map_err(|error| self.input_contract_error(tool_name, error))?;
            let context = binding.memory_context.ok_or_else(|| {
                ToolError::new("working_context requires the exact Runtime Memory binding")
            })?;
            runtime::working_context::authorize_session_binding(
                binding.session_id,
                &context.session_id,
            )
            .map_err(ToolError::new)?;
            let services = self
                .upgrade_runtime_services()
                .ok_or_else(|| ToolError::new("working context Runtime unavailable"))?;
            // The artifact visibility scopes this call is authorized for: the
            // authenticated Session, plus the execution this turn belongs to.
            // An authorized tool call is not a license to read every artifact.
            let mut visibility_scopes = vec![format!("session:{}", context.session_id)];
            if let Some(decision) = binding.execution_decision {
                if let Some(execution) = decision.execution_graph_ref.as_ref() {
                    if !execution.trim().is_empty() {
                        visibility_scopes.push(format!("execution:{}", execution));
                    }
                }
            }
            let output = services
                .working_context_command(
                    context,
                    binding.action_id.unwrap_or(""),
                    input,
                    visibility_scopes,
                )
                .await
                .map_err(ToolError::new)?;
            return serde_json::to_string(&output)
                .map_err(|error| ToolError::new(error.to_string()));
        }
        if tool_name == "context_retrieve" {
            let input: ContextRetrieveRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            return self.execute_context_retrieve(input, binding).await;
        }
        if tool_name == "evidence_retrieve" {
            let input: EvidenceRetrieveToolRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            return self
                .execute_evidence_retrieve(input, binding.session_id, binding.authorized_scopes)
                .await;
        }
        if is_unified_read_tool(tool_name) {
            let input: UnifiedReadRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            return self.execute_unified_read(input, binding).await;
        }
        if tool_name == "runtime_capabilities" {
            let input: RuntimeCapabilitiesRequest = serde_json::from_value(value)
                .map_err(|error| self.input_contract_error(tool_name, error))?;
            let leased_decision = self
                .runtime_execution_decision
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let agent_catalog = self
                .upgrade_runtime_services()
                .and_then(|services| services.definition_registry().runnable_agent_catalog().ok());
            return serde_json::to_string_pretty(
                &runtime::runtime_capabilities_response_with_leased_decision_and_tools(
                    &input.intent,
                    input.surface.as_deref(),
                    input.profile.as_deref(),
                    input.detail.as_deref(),
                    leased_decision.as_ref(),
                    &self.available_tool_names(),
                    agent_catalog.as_deref(),
                ),
            )
            .map_err(|error| ToolError::new(error.to_string()));
        }
        if tool_name == "read_mcp_resource_tool" {
            if let Some(uri) = value
                .get("uri")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
            {
                if uri.starts_with("session://") || uri.starts_with("memory:") {
                    return Err(ToolError::new(
                        "Session and Memory evidence references are audit locators, not MCP resources. Use `context_retrieve` and its returned `read_request` or `next_request` to read authorized content.",
                    ));
                }
            }
        }
        let service = binding.tool_lease.map(|lease| lease.snapshot().mcp.clone())
            .unwrap_or_else(|| self.tool_host.pin_snapshot().snapshot().mcp.clone())
            .ok_or_else(|| {
                ToolError::new(format!(
                    "runtime tool `{tool_name}` is unavailable without configured MCP servers"
                ))
            })?;
        match tool_name {
            "mcp_tool" => {
                serde_json::from_value::<McpToolRequest>(value.clone())
                    .map_err(|error| self.input_contract_error(tool_name, error))?;
            }
            "list_mcp_resources_tool" => {
                serde_json::from_value::<ListMcpResourcesRequest>(value.clone())
                    .map_err(|error| self.input_contract_error(tool_name, error))?;
            }
            "read_mcp_resource_tool" => {
                serde_json::from_value::<ReadMcpResourceRequest>(value.clone())
                    .map_err(|error| self.input_contract_error(tool_name, error))?;
            }
            _ => {}
        }
        let tool_name = tool_name.to_string();
        runtime::ToolExecutionPlane::adapt_blocking(move || {
            let output = match tool_name.as_str() {
                "mcp_tool" => {
                    let input: McpToolRequest = serde_json::from_value(value).map_err(|error| {
                        ToolError::new(format!("invalid tool input JSON: {error}"))
                    })?;
                    let qualified_name = input
                        .qualified_name
                        .or(input.tool)
                        .ok_or_else(|| ToolError::new("missing required field `qualifiedName`"))?;
                    let (server, tool) = parse_qualified_mcp_name(&qualified_name)?;
                    serde_json::to_value(
                        service
                            .call_tool(mcp::McpToolCallRequest {
                                server,
                                tool,
                                input: input.arguments.unwrap_or_else(|| serde_json::json!({})),
                            })
                            .map_err(|error| ToolError::new(error.to_string()))?,
                    )
                }
                "list_mcp_resources_tool" => {
                    let input: ListMcpResourcesRequest =
                        serde_json::from_value(value).map_err(|error| {
                            ToolError::new(format!("invalid tool input JSON: {error}"))
                        })?;
                    serde_json::to_value(
                        service
                            .list_resources(input.server.as_deref())
                            .map_err(|error| ToolError::new(error.to_string()))?,
                    )
                }
                "read_mcp_resource_tool" => {
                    let input: ReadMcpResourceRequest =
                        serde_json::from_value(value).map_err(|error| {
                            ToolError::new(format!("invalid tool input JSON: {error}"))
                        })?;
                    serde_json::to_value(
                        service
                            .read_resource(&input.server, &input.uri)
                            .map_err(|error| ToolError::new(error.to_string()))?,
                    )
                }
                _ => {
                    let (server, tool) = parse_qualified_mcp_name(&tool_name)?;
                    serde_json::to_value(
                        service
                            .call_tool(mcp::McpToolCallRequest {
                                server,
                                tool,
                                input: value,
                            })
                            .map_err(|error| ToolError::new(error.to_string()))?,
                    )
                }
            }
            .map_err(|error| ToolError::new(error.to_string()))?;
            serde_json::to_string_pretty(&output).map_err(|error| ToolError::new(error.to_string()))
        })
        .await
        .map_err(|error| ToolError::new(error.to_string()))?
    }

    /// Whole-node view from execution-graph truth: identity, status, result,
    /// evidence refs and the input/output edges around the node. Phase B of the
    /// unified read design, so a collaborator can inspect one node in a single
    /// read instead of stitching several tools together.
    // Keep the action-specific state machine out of the general dispatch future.
    async fn execute_agent_action_tool(
        &self,
        tool_name: &str,
        mut value: serde_json::Value,
        binding: RuntimeToolExecutionBinding<'_>,
        mut member: Option<&mut Option<runtime::step_snapshot::OriginalPreparedMemberCapability>>,
        member_results: Option<(&runtime::ToolProgressSink, usize)>,
    ) -> Result<String, ToolError> {
        // Keep the whole agent-action state machine off the caller's stack: the
        // actor resolution, member submit and dispatch futures are large and were
        // inlined into this frame. Boxing the body moves them to the heap; the
        // ownership, fences and receipt semantics are unchanged.
        Box::pin(async move {
            let original_action_input = value.clone();
            let services = self.upgrade_runtime_services().ok_or_else(|| {
                ToolError::new("Agent action requires the workspace RuntimeServices")
            })?;
            let original_root = binding.action_invocation.and_then(|capability| capability.root_physical_owner());
            let root_parent = original_root.as_ref().map(|physical| harness_contract::execution_graph::ExecutionParentBinding {
                execution_id: physical.graph_id.clone(), node_id: physical.node_id.clone(),
            });
            let actor = match root_parent.as_ref().or(binding.parent_execution) {
                Some(parent) => {
                    let trusted_root = binding
                        .execution_decision
                        .and_then(|decision| {
                            (decision.execution_graph_ref.as_deref()
                                == Some(parent.execution_id.as_str())
                                && decision.session_ref.as_deref() == binding.session_id
                                && decision
                                    .turn_ref
                                    .as_deref()
                                    .is_some_and(|turn| !turn.is_empty()))
                            .then(|| root_agent_action_actor(binding))
                        })
                        .transpose()
                        .map_err(|error| {
                            ToolError::new(error)
                        })?;
                    services
                        .resolve_agent_action_actor_for_attempt(
                            parent,
                            original_root.as_ref().map(|p| p.attempt).or(binding.parent_execution_attempt).ok_or_else(|| {
                                ToolError::new("Agent actions require the original node attempt")
                            })?,
                            trusted_root,
                        )
                        .await
                        .map_err(|error| {
                            ToolError::new(error)
                        })?
                }
                None => {
                    return Err(ToolError::new(
                        "Agent actions require an admitted execution graph and its authenticated parent binding",
                    ));
                }
            };
            let expected_revision = match value
                .as_object_mut()
                .and_then(|object| object.remove("expected_revision"))
            {
                None | Some(serde_json::Value::Null) => None,
                Some(serde_json::Value::Number(number)) => {
                    Some(number.as_u64().ok_or_else(|| {
                        self.input_contract_error(
                            tool_name,
                            "expected_revision must be a non-negative integer".to_string(),
                        )
                    })?)
                }
                Some(_) => {
                    return Err(self.input_contract_error(
                        tool_name,
                        "expected_revision must be a non-negative integer".to_string(),
                    ));
                }
            };
            // An exact Program reference and a search/page cursor are mutually
            // exclusive. When a weak model supplies both, honour the exact
            // reference instead of rejecting the whole action.
            if tool_name == "state_inspect" {
                if let Some(object) = value.as_object_mut() {
                    if object.contains_key("entry_ref") || object.contains_key("scope_ref") {
                        object.remove("page_cursor");
                        object.remove("query");
                    }
                }
            }
            let action = parse_agent_action(tool_name, value)
                .map_err(|error| {
                    self.input_contract_error(tool_name, error)
                })?;
            let resolved_content_ref = match &action {
                harness_contract::agent_action::AgentAction::ArtifactCommit(input) => {
                    Some(input.content_ref.clone())
                }
                _ => None,
            };
            let envelope = harness_contract::agent_action::AgentActionEnvelope {
                action_id: binding
                    .action_id
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| {
                        ToolError::new("Agent action requires a durable Runtime invocation id; payload hashes are not action identities")
                    })?
                    .to_string(),
                actor,
                expected_revision,
                action,
            };
            let mut observation = match member.as_deref_mut() {
                Some(candidate) => {
                    let (sink, index) = member_results.ok_or_else(|| {
                        ToolError::unknown("original member result carrier unavailable")
                    })?;
                    let capability = candidate.take().ok_or_else(|| {
                        ToolError::unknown("original member candidate unavailable")
                    })?;
                    match services.submit_agent_action_member(&envelope, capability).await {
                        runtime::tool_host::PreparedMemberSubmitOutcome::Committed(committed) => {
                            let observation = match committed.observation() {
                                runtime::tool_host::OriginalMemberObservation::Available(observation) => Some(observation.clone()),
                                runtime::tool_host::OriginalMemberObservation::Unavailable => None,
                            };
                            sink.record_original_member(index, std::sync::Arc::new(
                                runtime::tool_host::OriginalMemberSubmitOutcome::Committed(committed)));
                            observation.ok_or_else(|| ToolError::unknown("original member committed; observation unavailable"))?
                        }
                        runtime::tool_host::PreparedMemberSubmitOutcome::Stopped(publication) => {
                            return Err(original_member_stop_error(
                                sink, publication, "original member checked outcome unresolved",
                            ));
                        },
                    }
                },
                None => {
                    let capability = binding.action_invocation.ok_or_else(||
                        single_call_capability_refusal(tool_name))?;
                    services.submit_delegated_tool_action(capability, &envelope, tool_name, &original_action_input)
                        .await.map_err(|error| match error {
                            runtime::AgentActionServiceError::MemberUnknown(_) => ToolError::unknown(error.to_string()),
                            other => ToolError::new(other.to_string()),
                        })?
                }
            };
            drop(original_action_input);
            drop(member);
            let _ = member_results;
            Box::pin(async move {
            // `objective_complete_request` only commits the model-authored
            // request here. The durable Program projection lane is the sole
            // live reconciliation trigger: it asks ObjectiveSupervisor for a
            // verdict and wakes the root graph. Running the same reconciliation
            // synchronously in this foreground tool path raced that lane on the
            // Goal stream, producing a false failed tool receipt even when the
            // Objective terminal had already committed successfully.
            let should_dispatch = observation.status
                == harness_contract::agent_action::AgentActionStatus::Applied
                && !matches!(
                    envelope.action,
                    harness_contract::agent_action::AgentAction::StateInspect(_)
                );
            // Reconcile duplicate mutations too. The semantic write may have
            // survived a crash while its physical follow-up graph did not;
            // dispatch is deterministic and therefore safe to replay.
            if should_dispatch {
                let dispatch_context = runtime::AgenticDispatchContext {
                    session_id: envelope.actor.session_id.clone(),
                    turn_id: envelope.actor.turn_id.clone(),
                    model_lease: binding.model_lease.unwrap_or("default").to_string(),
                    permission_ceiling: binding.permission_ceiling,
                    resource_scopes: envelope.actor.resource_scopes.clone(),
                };
                if !matches!(
                    &envelope.action,
                    harness_contract::agent_action::AgentAction::TaskWithdraw(_)
                        | harness_contract::agent_action::AgentAction::TaskSupersede(_)
                ) {
                    reconcile_program_barrier(&services, &envelope.actor.program_id).await;
                }
                match services
                    .dispatch_agentic_followups(&envelope, dispatch_context.clone())
                    .await
                {
                    Ok(dispatches) if !dispatches.is_empty() => {
                        observation.actionable.push(format!(
                            "Runtime admitted {} real Agent execution graph(s)",
                            dispatches.len()
                        ));
                    }
                    Ok(_) => {}
                    Err(error) => {
                        // The Agent Action is already durable. Reporting the
                        // entire tool call as failed lies to the model and may
                        // cause duplicate semantic work. Preserve the applied
                        // receipt and expose physical dispatch as a retryable,
                        // independently observable follow-up state.
                        tracing::warn!(
                            action_id = %envelope.action_id,
                            program_id = %envelope.actor.program_id,
                            %error,
                            "Agent action committed while physical dispatch was deferred"
                        );
                        observation.actionable.push(format!(
                            "Semantic action committed; physical Agent dispatch is deferred and remains recoverable: {error}"
                        ));
                    }
                }
            }
            // A refused action must reach the model as a failed tool call.
            //
            // It used to arrive as a *successful* result carrying
            // `"status": "rejected"` somewhere inside a pretty-printed receipt. The
            // model read a completed tool call and re-sent the same bytes: one live
            // run emitted the identical string-typed `agent_action_batch` frame three
            // times, was refused twice on the durable log, and was told nothing on
            // either occasion.
            //
            // The model-step path already answers a refused frame in-step through
            // `preflight_tool_results` (P41/U2). This is the tool path, and it owed
            // the same obligation - the refusal is only useful if the thing that
            // emitted the frame can read it.
            if matches!(
                observation.status,
                harness_contract::agent_action::AgentActionStatus::Rejected
                    | harness_contract::agent_action::AgentActionStatus::Blocked
            ) {
                let error = observation.error.as_ref();
                let code = error
                    .map(|error| error.code.as_str())
                    .unwrap_or("action_refused");
                let message = error
                    .map(|error| error.message.as_str())
                    .unwrap_or("Runtime refused this action");
                let guidance = if observation.actionable.is_empty() {
                    String::new()
                } else {
                    format!("\nRuntime guidance: {}", observation.actionable.join("; "))
                };
                // The structured receipt stays inside the failure, verbatim, so a
                // caller that wants to deserialize the observation still can. What
                // changes is that the call is now marked failed, which is the part
                // the model reads.
                let receipt = serialize_agent_action_receipt(
                    &observation,
                    resolved_content_ref.as_deref(),
                )
                .unwrap_or_else(|_: serde_json::Error| String::new());
                return Err(ToolError::new(format!(
                    "Runtime did not execute `{}`: {code}: {message}. \
                     Nothing from it ran and no state changed. \
                     Re-emit the same intended action with the corrected arguments.{guidance}\n\
                     Structured receipt: {receipt}",
                    envelope.action.kind()
                )));
            }
            // A model that declares itself blocked by a missing tool is usually
            // wrong, and nothing in the framework ever checked.
            //
            // One live run reached its terminal with `blocked_reason`: "Artifact
            // creation and issue classification tools are not available" - while the
            // Gateway log for that same request shows `artifact_commit` and
            // `message_publish` sitting in the exposed set. It gave up over tools it
            // was holding, which is the one19 shape returning at the most expensive
            // possible moment.
            //
            // Runtime knows the exposed set. When the model says it cannot act, the
            // answer travels in the same result, so the claim is checkable at the
            // moment it is made rather than discovered in a post-mortem.
            let declares_blocked = matches!(
                envelope.action,
                harness_contract::agent_action::AgentAction::ObjectiveCompleteRequest(ref input)
                    if input.blocked
            ) || matches!(
                envelope.action,
                harness_contract::agent_action::AgentAction::ObjectiveReview(ref input)
                    if input.decision
                        == harness_contract::agent_action::ObjectiveReviewDecision::Blocked
            );
            if declares_blocked {
                let mut names = self
                    .tool_host
                    .pin_snapshot()
                    .snapshot()
                    .catalog
                    .definitions(None)
                    .into_iter()
                    .map(|definition| definition.name)
                    .collect::<Vec<_>>();
                names.sort();
                observation.actionable.push(format!(
                    "You reported being blocked. These tools ARE exposed in this request: \
                     [{}]. If your reason names one of them as unavailable, that is not \
                     correct - use it. If the real obstacle is a missing fact rather than a \
                     missing tool, name the fact.",
                    names.join(", ")
                ));
            }
            return serialize_agent_action_receipt(&observation, resolved_content_ref.as_deref())
                .map_err(|error| ToolError::new(error.to_string()));
            }).await
        }).await
    }

    async fn read_graph_node(&self, graph_id: &str, node_id: &str) -> Result<String, ToolError> {
        let services = self.upgrade_runtime_services().ok_or_else(|| {
            ToolError::new("`read_ref` node:// requires the workspace RuntimeServices")
        })?;
        let graph = services
            .graph_state_store()
            .load_async(graph_id.to_string())
            .await
            .map_err(|error| {
                ToolError::new(format!(
                    "node read could not load graph `{graph_id}`: {error}"
                ))
            })?;
        let Some(spec) = graph.nodes.iter().find(|spec| spec.id == node_id) else {
            return Err(ToolError::new(format!(
                "graph `{graph_id}` has no node `{node_id}`"
            )));
        };
        let result = graph.node_results.get(node_id);
        let value = serde_json::json!({
            "graph_id": graph.id,
            "graph_revision": graph.revision,
            "node_id": node_id,
            "kind": spec.kind,
            "executor": spec.executor_kind,
            "status": graph.node_statuses.get(node_id),
            "result_ref": result.and_then(|result| result.result_ref.clone()),
            "summary": result.and_then(|result| result.summary.clone()),
            "evidence_refs": result
                .map(|result| result.evidence_refs.clone())
                .unwrap_or_default(),
            "failure": result.and_then(|result| result.failure.clone()),
            "usage": result.map(|result| result.usage.clone()),
            "inputs": graph
                .edges
                .iter()
                .filter(|edge| edge.to == node_id)
                .map(|edge| serde_json::json!({ "from": edge.from, "kind": edge.kind }))
                .collect::<Vec<_>>(),
            "outputs": graph
                .edges
                .iter()
                .filter(|edge| edge.from == node_id)
                .map(|edge| serde_json::json!({ "to": edge.to, "kind": edge.kind }))
                .collect::<Vec<_>>(),
        });
        serde_json::to_string_pretty(&value).map_err(|error| ToolError::new(error.to_string()))
    }

    /// One read entry for every Runtime-addressable fact. The reference scheme
    /// selects an existing authorized reader, so authorization, revision fences,
    /// and durability are unchanged. This is a facade, not a second data path.
    async fn execute_unified_read(
        &self,
        input: UnifiedReadRequest,
        binding: RuntimeToolExecutionBinding<'_>,
    ) -> Result<String, ToolError> {
        // `node://` is a whole execution-graph node view, not a delegation to a
        // program reader; resolve it directly from graph truth.
        if let harness_contract::refs::Address::Node { graph, node } =
            harness_contract::refs::Address::parse(&input.reference)
                .map_err(|error| ToolError::new(error.to_string()))?
        {
            return self.read_graph_node(&graph, &node).await;
        }
        // The same read of the same immutable reference has the same answer, so the
        // second one is answered with the receipt instead of the bytes.
        //
        // One live run issued the identical `{"limit": 64, "reference":
        // "artifact:..."}` six times. The byte-identical result stub never fired,
        // because a paged read is not byte-identical once the envelope carries a
        // cursor or a receipt id - so the one shape of repeat the framework could
        // already see was exactly the one it missed.
        //
        // Scoped to the session and the reading Agent, not the turn: a reference is
        // immutable and the answer does not become different because a turn ended.
        // The receipt names how to get the content again, so nothing is withheld.
        let read_scope = runtime::repetition_guard::RepetitionScope::reader(
            binding.session_id,
            binding
                .memory_context
                .as_ref()
                .map(|context| context.agent_id.as_str())
        );
        // The key is the question itself, not a hash of it: it is short, and a hash
        // here would only obscure what is being compared.
        let read_key = format!(
            "{}|{}|{}",
            input.reference,
            input.cursor.as_deref().unwrap_or(""),
            input.limit.unwrap_or(0)
        );
        // Answer the repeat once, then serve the content again.
        //
        // Withholding durable bytes and naming a way back that is absent four times
        // out of five trapped a model into re-issuing the same read twenty-five
        // times, and the run was reported as a redundant-read loop. Naming only
        // exposed tools removes half of that; this removes the rest. A model that
        // asks again after being told has a reason - it needs the bytes to write
        // what it is writing - and a hint is not a substitute for content.
        //
        // The bound is still there: the duplicate is answered once per scope, so a
        // model polling an unchanged reference is still told, and a model that
        // genuinely needs the content gets it on the next ask.
        // The repeat is answered with the same persistent envelope as the first
        // read. Nothing is withheld: the receipt names how to get the content
        // again, and the bytes come with it so the answer stays sealable.
        let mut already_served_notice: Option<String> = None;
        if runtime::repetition_guard::served_read_count(&read_scope, &read_key) == 2 {
            // Name only tools this request actually exposes.
            //
            // The first version told the model to re-read through
            // `evidence_retrieve` unconditionally. That tool is exposed in about a
            // fifth of requests, so four times out of five the receipt pointed at
            // something the model could not call - while the content it named had
            // just been withheld. The model did the only thing left to it and
            // re-issued `read_ref`, twenty-five times against one artifact, and the
            // run was reported as a redundant-read loop.
            //
            // It was not a loop. It was a model trapped by an instruction the
            // framework could not honor, which is the same layer fracture as telling
            // a model its tools are empty while it still owes work.
            let exposed = self
                .tool_host
                .pin_snapshot()
                .snapshot()
                .catalog
                .definitions(None)
                .into_iter()
                .map(|definition| definition.name)
                .collect::<std::collections::BTreeSet<_>>();
            // Tools that can return durable bytes again, in the order worth trying.
            let readers = ["read_ref", "evidence_retrieve", "context_retrieve", "read_file"]
                .into_iter()
                .filter(|tool| exposed.contains(*tool))
                .collect::<Vec<_>>();
            let way_back = if readers.is_empty() {
                "Runtime cannot name a tool in this request that returns these bytes \
                 again. If you need the content, say so explicitly and state what you \
                 cannot complete without it - do not re-issue this read."
                    .to_string()
            } else {
                format!(
                    "To get these bytes again, use {} - it is exposed in this request. \
                     Pass the same `reference`; for `read_ref` the earlier `cursor` \
                     pages further.",
                    readers
                        .iter()
                        .map(|tool| format!("`{tool}`"))
                        .collect::<Vec<_>>()
                        .join(" or ")
                )
            };
            already_served_notice = Some(format!(
                "Runtime already returned this exact read (same reference, same \
                 cursor, same limit) in this session. The durable bytes are repeated \
                 here, so this answer stays readable and sealable. {way_back} To read \
                 something else, name a different `reference`."
            ));
        }
        let (delegate, mut delegated) = match input.program_directory_inspect_input().map_err(|error| ToolError::new(error.to_string()))? {
            Some(derived) => ("state_inspect", derived),
            None => unified_read_delegation(&input.reference, input.cursor.as_deref()).map_err(ToolError::new)?,
        };
        // A delegated Agent action needs the original owner's action
        // capability for this same call. Without it the delegated action
        // cannot be authorized, and the old opaque "original single-call
        // capability unavailable" Unknown blocked the whole node. Name what
        // is actually missing instead.
        if is_agent_action_tool(delegate) && binding.action_invocation.is_none() {
            // The call is refused before it runs: the delegated reader is an
            // Agent action and this call carries no original action
            // capability, so nothing was executed. The refusal is reported
            // as such, and the runtime settles the call against it.
            return Err(ToolError::refused_before_effect(format!(
                "`read_ref` cannot serve the reference `{}` in this call: the delegated reader `{delegate}` is an Agent action and this call carries no original action capability; call `{delegate}` directly with the same target",
                input.reference
            )));
        }
        if let Some(limit) = input.limit {
            if delegate != "state_inspect" {
                delegated["limit"] = serde_json::json!(limit);
            }
        }
        if let Some(cursor) = input.cursor {
            match delegate {
                "state_inspect" => {},
                "context_retrieve" => delegated["content_cursor"] = serde_json::json!(cursor),
                _ => delegated["cursor"] = serde_json::json!(cursor),
            }
        }
        let output =
            Box::pin(self.execute_runtime_tool_with_binding(delegate, delegated, binding)).await?;
        match already_served_notice {
            Some(notice) => Ok(merge_already_served_notice(&output, notice)?),
            None => Ok(output),
        }
    }

    async fn execute_context_retrieve(
        &self,
        input: ContextRetrieveRequest,
        binding: RuntimeToolExecutionBinding<'_>,
    ) -> Result<String, ToolError> {
        // Infer the source from an exact reference instead of rejecting a model
        // that named the reference but omitted or mismatched the source. The
        // reference prefix is authoritative for what is being read.
        let mut input = input;
        if input.entry_ref.is_some()
            && !matches!(
                input.source,
                ContextRetrieveSource::Program
                    | ContextRetrieveSource::Fact
                    | ContextRetrieveSource::Matrix
            )
        {
            input.source = match input.entry_ref.as_deref() {
                Some(reference) if reference.starts_with("fact:") => ContextRetrieveSource::Fact,
                Some(reference) if reference.starts_with("matrix:") => {
                    ContextRetrieveSource::Matrix
                }
                _ => ContextRetrieveSource::Program,
            };
        } else if input.memory_id.is_some() && input.source != ContextRetrieveSource::Memory {
            input.source = ContextRetrieveSource::Memory;
        }
        let query = input
            .query
            .as_deref()
            .map(str::trim)
            .filter(|query| !query.is_empty())
            .map(str::to_string);
        let session_id = binding
            .session_id
            .filter(|session_id| !session_id.trim().is_empty())
            .ok_or_else(|| {
                ToolError::new("context_retrieve requires a Runtime-bound session identity")
            })?
            .to_string();
        let services = self.upgrade_runtime_services().ok_or_else(|| {
            ToolError::new("context_retrieve requires the workspace RuntimeServices")
        })?;
        let limit = input.limit.unwrap_or(8).clamp(1, 16);
        if input.cursor.is_some()
            && (input.memory_id.is_some()
                || input.entry_ref.is_some()
                || input.message_id.is_some()
                || input.sequence.is_some())
        {
            return Err(ToolError::new(
                "directory cursor cannot be combined with an exact read",
            ));
        }
        if (input.message_id.is_some()
            || input.sequence.is_some()
            || input.block_cursor.is_some()
            || input.block_limit.is_some()
            || input.before_sequence.is_some())
            && input.source != ContextRetrieveSource::SessionHistory
        {
            return Err(ToolError::new(
                "message selectors apply only to source=session_history",
            ));
        }
        if (input.block_cursor.is_some() || input.block_limit.is_some())
            && input.message_id.is_none()
            && input.sequence.is_none()
        {
            return Err(ToolError::new(
                "block controls require an exact message selector",
            ));
        }
        if input.message_digest.is_some()
            && (input.source != ContextRetrieveSource::SessionHistory
                || (input.message_id.is_none() && input.sequence.is_none()))
        {
            return Err(ToolError::new(
                "message_digest requires an exact Session message read",
            ));
        }
        if input.entry_ref.is_some()
            && !matches!(
                input.source,
                ContextRetrieveSource::Program
                    | ContextRetrieveSource::Fact
                    | ContextRetrieveSource::Matrix
            )
        {
            return Err(ToolError::new(
                "entry_ref requires source=program, fact or matrix",
            ));
        }
        if input.content_cursor.is_some()
            && !((input.source == ContextRetrieveSource::Memory && input.memory_id.is_some())
                || (matches!(
                    input.source,
                    ContextRetrieveSource::Fact | ContextRetrieveSource::Matrix
                ) && input.entry_ref.is_some()))
        {
            return Err(ToolError::new(
                "content_cursor requires an exact Memory, Fact or Matrix read",
            ));
        }
        if input.memory_id.is_some() && input.source != ContextRetrieveSource::Memory {
            return Err(ToolError::new("memory_id is valid only with source=memory"));
        }
        if input.source == ContextRetrieveSource::Memory
            && input.memory_id.is_some()
            && query.is_some()
        {
            return Err(ToolError::new(
                "memory retrieval accepts either query or memory_id, not both",
            ));
        }

        if input.parent_ref.is_some() && input.source != ContextRetrieveSource::Fact {
            return Err(ToolError::new("parent_ref requires source=fact"));
        }
        let value = match input.source {
            ContextRetrieveSource::Fact | ContextRetrieveSource::Matrix => {
                self.retrieve_reality_context(&input, binding, &services, limit)
                    .await?
            }
            ContextRetrieveSource::Memory => {
                if input
                    .scope
                    .is_some_and(|scope| scope != ContextRetrieveScope::Current)
                {
                    return Err(ToolError::new(
                        "memory retrieval uses only the current Runtime Binding",
                    ));
                }
                let Some(manager) = services.memory_manager() else {
                    return serialize_context_result(&serde_json::json!({
                        "kind": "runtime.context_retrieval",
                        "source": "memory",
                        "scope": "current_binding",
                        "status": "degraded",
                        "reason": "memory manager is not configured",
                        "selected": [],
                    }))
                    .map_err(|error| ToolError::new(error.to_string()));
                };
                let Some(context) = binding.memory_context.cloned() else {
                    return serialize_context_result(&serde_json::json!({
                        "kind": "runtime.context_retrieval",
                        "source": "memory",
                        "scope": "current_binding",
                        "status": "degraded",
                        "reason": "Runtime did not supply an exact Memory Binding",
                        "selected": [],
                    }))
                    .map_err(|error| ToolError::new(error.to_string()));
                };
                let kernel = memory::MemoryKernel::new(manager);
                if let Some(memory_id) = input
                    .memory_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|memory_id| !memory_id.is_empty())
                {
                    let memory_id = uuid::Uuid::try_parse(memory_id)
                        .map_err(|_| ToolError::new("memory_id must be a valid Memory UUID"))?;
                    let entry = kernel
                        .retrieve_visible_entry(&context, memory_id)
                        .await
                        .map_err(|error| ToolError::new(error.to_string()))?;
                    let selected = entry
                        .map(|entry| -> Result<serde_json::Value, ToolError> {
                            let mut revision = Sha256::new();
                            revision.update(entry.id.as_bytes());
                            revision.update(entry.updated_at.to_rfc3339().as_bytes());
                            revision.update([0]);
                            revision.update(entry.content.as_bytes());
                            let digest = format!("sha256:{:x}", revision.finalize());
                            let page = evidence_content_page(
                                &entry.content,
                                &digest,
                                &EvidenceRetrieveToolRequest {
                                    evidence_ref: format!("memory:{}", entry.id),
                                    query: None,
                                    limit: Some(limit),
                                    cursor: input.content_cursor.clone(),
                                },
                            )?;
                            let content = page["chunks"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .filter_map(|chunk| chunk["content"].as_str())
                                .collect::<String>();
                            let next_request = page["next_cursor"].as_str().map(|cursor| {
                                serde_json::json!({
                                    "source": "memory", "memory_id": entry.id,
                                    "content_cursor": cursor, "limit": limit,
                                })
                            });
                            Ok(serde_json::json!({
                                "memory_id": entry.id,
                                "source_kind":"memory", "ref":format!("memory:{}",entry.id), "source_time":entry.updated_at, "information_status":"visible_entry",
                                "read_request":{"source":"memory","memory_id":entry.id},
                                "layer": format!("{:?}", entry.layer),
                                "category": format!("{:?}", entry.category),
                                "title": entry.title,
                                "content": content,
                                "content_truncated": page["truncated"],
                                "revision_digest": digest,
                                "next_request": next_request,
                                "scope": entry.scope.to_string(),
                                "updated_at": entry.updated_at,
                                "evidence_ref": format!("memory:{}", entry.id),
                            }))
                        })
                        .transpose()?
                        .into_iter()
                        .collect::<Vec<_>>();
                    serde_json::json!({
                        "kind": "runtime.context_retrieval",
                        "source": "memory",
                        "scope": "current_binding",
                        "status": "completed",
                        "memory_id": memory_id,
                        "selected_count": selected.len(),
                        "selected": selected,
                        "authorization": "exact Runtime Memory Binding",
                    })
                } else {
                    let query = query.as_deref().ok_or_else(|| {
                        ToolError::new("memory retrieval requires query or memory_id")
                    })?;
                    let (recommendations, recommendation_error) = if input.cursor.is_none() {
                        match kernel.retrieve_packet_preview(&context, query, limit, 8_192).await {
                            Ok(packet) => (packet.selected.iter().map(|item| serde_json::json!({
                                "memory_id":item.atom.id, "title":item.atom.title, "preview":item.content_preview,
                                "reason":item.reason, "read_request":{"source":"memory","scope":"current","memory_id":item.atom.id}
                            })).collect::<Vec<_>>(), None),
                            Err(error) => (Vec::new(), Some(error.to_string())),
                        }
                    } else {
                        (Vec::new(), None)
                    };
                    let page = kernel
                        .discover_page(&context, query, input.cursor.as_deref(), limit)
                        .await
                        .map_err(|error| ToolError::new(error.to_string()))?;
                    serde_json::json!({
                        "kind": "runtime.context_retrieval", "source":"memory", "scope":"current_binding",
                        "status":"completed", "query":query,
                        "selected":page.selected.iter().map(|item| serde_json::json!({
                            "source_kind":"memory", "ref":format!("memory:{}",item.atom.id), "memory_id":item.atom.id,
                            "revision":item.revision, "scope":item.scope.scope_key(), "source_time":item.updated_at,
                            "information_status":item.atom.state, "layer":format!("{:?}",item.atom.layer),
                            "title":item.atom.title, "preview":item.preview, "evidence_ref":item.atom.evidence_pointer,
                            "read_request":{"source":"memory","scope":"current","memory_id":item.atom.id}
                        })).collect::<Vec<_>>(),
                        "selected_count":page.selected.len(), "truncated":page.next_cursor.is_some(),
                        "next_cursor":page.next_cursor,
                        "next_request":page.next_cursor.as_ref().map(|cursor| serde_json::json!({"source":"memory","scope":"current","query":query,"limit":limit,"cursor":cursor})),
                        "coverage":{"kind":"authorized_lexical_catalog", "order":"stable_memory_id", "consistency":"scope_revision_snapshot",
                            "complete":page.next_cursor.is_none(), "scope_revisions":page.scope_revisions},
                        "ranked_recommendations":recommendations,
                        "recommendation_coverage":{"kind":"bounded_hybrid_recall", "computed":input.cursor.is_none(), "complete":false, "degraded_reason":recommendation_error},
                    })
                }
            }
            ContextRetrieveSource::Artifact => {
                if input
                    .scope
                    .is_some_and(|scope| scope != ContextRetrieveScope::Current)
                    || input.session_id.is_some()
                {
                    return Err(ToolError::new(
                        "Artifact discovery uses only the current Runtime scope grants",
                    ));
                }
                let mut scopes = binding.authorized_scopes.to_vec();
                scopes.push(format!("session:{session_id}"));
                let page = services
                    .artifact_store()
                    .discover_page(
                        &scopes,
                        query.as_deref().unwrap_or(""),
                        input.cursor.as_deref(),
                        limit,
                    )
                    .await
                    .map_err(|error| ToolError::new(error.to_string()))?;
                let next = page.next_cursor.as_ref().map(|cursor| {
                    let mut request =
                        serde_json::json!({"source":"artifact","limit":limit,"cursor":cursor});
                    if let Some(query) = &query {
                        request["query"] = serde_json::json!(query);
                    }
                    request
                });
                serde_json::json!({"kind":"runtime.context_retrieval","source":"artifact","scope":"current_binding","status":"completed",
                    "selected_count":page.records.len(),"selected":page.records.iter().map(|record| serde_json::json!({
                        "source_kind":"artifact", "ref":record.content_reference().selector, "sha256":record.sha256,
                        "bytes":record.bytes,"media_type":record.media_type,"scope":record.visibility_scope,
                        "source_time":i64::try_from(record.created_at_ms).ok().and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis).map(|time| time.to_rfc3339()),
                        "preview":format!("{}; {} bytes",record.media_type,record.bytes),"information_status":"immutable_content",
                        "read_tool":"evidence_retrieve", "read_request":{"evidence_ref":record.content_reference().selector}
                    })).collect::<Vec<_>>(),"next_cursor":page.next_cursor,"next_request":next,
                    "coverage":{"kind":"authorized_artifact_metadata", "query_scope":"id_sha256_media_type", "consistency":"first_page_creation_snapshot",
                        "complete":page.next_cursor.is_none()},})
            }
            ContextRetrieveSource::Program => {
                if input
                    .scope
                    .is_some_and(|scope| scope != ContextRetrieveScope::Current)
                    || input.session_id.is_some()
                {
                    return Err(ToolError::new(
                        "Program discovery uses only the current Runtime Program binding",
                    ));
                }
                let mut request = serde_json::json!({"wait_for_workers":false});
                if let Some(query) = &query {
                    request["query"] = serde_json::json!(query);
                }
                if let Some(reference) = &input.entry_ref {
                    request["entry_ref"] = serde_json::json!(reference);
                }
                if let Some(cursor) = &input.cursor {
                    request["page_cursor"] = serde_json::json!(cursor);
                }
                // Delegation to the existing read-only action retains its exact
                // actor/Program fence and never creates a second projection.
                let output = Box::pin(self.execute_runtime_tool_with_binding(
                    "state_inspect",
                    request,
                    binding,
                ))
                .await?;
                let observation: harness_contract::agent_action::AgentActionObservation =
                    serde_json::from_str(&output)
                        .map_err(|error| ToolError::new(error.to_string()))?;
                if observation.status == harness_contract::agent_action::AgentActionStatus::Rejected
                {
                    return Err(ToolError::new(observation.error.map_or_else(
                        || "Program discovery rejected".into(),
                        |error| error.message,
                    )));
                }
                let projection = observation.projection.unwrap_or(serde_json::Value::Null);
                let selected = projection["entries"].as_array().map(|entries| entries.iter().map(|entry| {
                    let mut item = entry.clone();
                    item["ref"] = entry["entry_ref"].clone();
                    item["source_time"] = entry.get("created_at_ms").or_else(||entry.get("updated_at_ms")).cloned().unwrap_or(serde_json::Value::Null);
                    item["information_status"] = entry.get("status").cloned().unwrap_or_else(||serde_json::json!("revisioned_projection"));
                    item["preview"] = entry.get("title").cloned().unwrap_or_else(||serde_json::json!(entry["entry_ref"]));
                    item["content_read_request"] = entry["read_request"].clone();
                    item["read_request"] = serde_json::json!({"source":"program", "entry_ref":entry["entry_ref"]});
                    item
                }).collect::<Vec<_>>()).unwrap_or_default();
                let next = projection["next_page_cursor"].as_str().map(|cursor| {
                    let mut request = serde_json::json!({"source":"program", "cursor":cursor});
                    if let Some(query) = &query {
                        request["query"] = serde_json::json!(query);
                    }
                    request
                });
                serde_json::json!({"kind":"runtime.context_retrieval", "source":"program", "scope":"current_binding",
                    "status":"completed", "program_id":observation.program_id, "revision":observation.revision,
                    "selected_count":selected.len(), "selected":selected, "next_cursor":projection["next_page_cursor"],
                    "next_request":next, "coverage":projection["coverage"],
                    "exact":input.entry_ref.as_ref().map(|_| &projection),})
            }
            ContextRetrieveSource::SessionCatalog => {
                let query = query
                    .as_deref()
                    .ok_or_else(|| ToolError::new("session_catalog requires a focused query"))?;
                // `session_catalog` is always a workspace-wide discovery (the
                // scope below is fixed), so a different model-supplied scope is
                // ignored rather than rejected.
                let Some(history) = services.session_history_reader() else {
                    return serialize_context_result(&serde_json::json!({"kind":"runtime.context_retrieval","source":"session_catalog","status":"degraded","reason":"session history reader is not configured","selected":[]})).map_err(|e|ToolError::new(e.to_string()));
                };
                let page = history
                    .discover_context(
                        session::SessionDiscoveryFilter {
                            kind: session::SessionDiscoveryKind::Sessions,
                            scope: session::SessionDiscoveryScope::Workspace,
                            current_session_id: session_id.clone(),
                            authorized_session_ids: vec![session_id.clone()],
                            query: Some(query.to_owned()),
                            before_sequence: None,
                        },
                        input.cursor.as_deref(),
                        limit,
                    )
                    .await
                    .map_err(|e| ToolError::new(e.to_string()))?;
                let next=page.next_cursor.as_ref().map(|cursor|serde_json::json!({"source":"session_catalog","scope":"workspace_sessions","query":query,"cursor":cursor,"limit":limit}));
                serde_json::json!({"kind":"runtime.context_retrieval","source":"session_catalog","scope":"workspace_sessions","status":"completed","query":query,
                    "selected":page.sessions.iter().map(|record|serde_json::json!({
                        "source_kind":"session","ref":format!("session://{}",record.session_id),"session_id":record.session_id,
                        "title":session_record_title(record),"preview":session_record_title(record),"platform":record.platform,
                        "information_status":record.status,"scope":"same_workspace_and_actor","source_time":record.last_activity,
                        "revision":format!("{:x}",Sha256::digest(serde_json::to_vec(record).unwrap_or_default())),
                        "message_count":record.message_count,"read_request":{"source":"session_history","scope":"explicit_session","session_id":record.session_id,"limit":limit}
                    })).collect::<Vec<_>>(),"selected_count":page.sessions.len(),"next_cursor":page.next_cursor,"next_request":next,"truncated":next.is_some(),
                    "coverage":{"order":"stable_session_id","consistency":"first_page_creation_snapshot","metadata":"latest_observed_activity","complete":next.is_none()},
                    "authorization":"same durable workspace and actor identity"})
            }
            ContextRetrieveSource::SessionHistory => {
                let Some(history) = services.session_history_reader() else {
                    return serialize_context_result(&serde_json::json!({
                        "kind": "runtime.context_retrieval",
                        "source": "session_history",
                        "scope": "current",
                        "status": "degraded",
                        "reason": "session history reader is not configured",
                        "selected": [],
                    }))
                    .map_err(|error| ToolError::new(error.to_string()));
                };
                let retrieval_scope = input.scope.unwrap_or(ContextRetrieveScope::Current);
                let mut authorized_sessions =
                    std::collections::BTreeSet::from([session_id.clone()]);
                for relation in services.session_relations().relations_for(&session_id) {
                    if relation.from_session_id == session_id {
                        authorized_sessions.insert(relation.to_session_id);
                    } else if relation.to_session_id == session_id {
                        authorized_sessions.insert(relation.from_session_id);
                    }
                }
                let target_session_id = match retrieval_scope {
                    ContextRetrieveScope::Current => session_id.clone(),
                    ContextRetrieveScope::ExplicitSession => input
                        .session_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .ok_or_else(|| {
                            ToolError::new(
                                "explicit_session retrieval requires a target session_id",
                            )
                        })?
                        .to_string(),
                    ContextRetrieveScope::RelatedSessions => session_id.clone(),
                    ContextRetrieveScope::WorkspaceSessions => session_id.clone(),
                };
                let explicitly_authorized = authorized_sessions.contains(&target_session_id);
                let workspace_authorized = if retrieval_scope
                    == ContextRetrieveScope::ExplicitSession
                    && !explicitly_authorized
                {
                    history
                        .can_read_session(&session_id, &target_session_id)
                        .await
                        .map_err(|error| ToolError::new(error.to_string()))?
                } else {
                    false
                };
                if retrieval_scope == ContextRetrieveScope::ExplicitSession
                    && !explicitly_authorized
                    && !workspace_authorized
                {
                    return Err(ToolError::new(format!(
                        "target Session `{target_session_id}` is outside the current Session's durable workspace/actor boundary and has no explicit relation"
                    )));
                }
                if input.message_id.is_some() && input.sequence.is_some() {
                    return Err(ToolError::new(
                        "exact Session retrieval accepts message_id or sequence, not both",
                    ));
                }
                if input.message_id.is_some() || input.sequence.is_some() {
                    if query.is_some()
                        || retrieval_scope == ContextRetrieveScope::RelatedSessions
                        || retrieval_scope == ContextRetrieveScope::WorkspaceSessions
                        || input.before_sequence.is_some()
                    {
                        return Err(ToolError::new(
                            "exact Session retrieval cannot be combined with query, related_sessions, or before_sequence",
                        ));
                    }
                    let message = if let Some(message_id) = input
                        .message_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                    {
                        history
                            .message_by_stable_id(&target_session_id, message_id)
                            .await
                    } else {
                        let sequence = input.sequence.ok_or_else(|| {
                            ToolError::new("exact Session retrieval requires a sequence")
                        })?;
                        history
                            .message_by_sequence(&target_session_id, sequence)
                            .await
                    }
                    .map_err(|error| ToolError::new(error.to_string()))?;
                    let Some(message) = message else {
                        return Err(ToolError::new("authorized Session message does not exist"));
                    };
                    let digest = format!("{:x}", Sha256::digest(message.content_json.as_bytes()));
                    if input
                        .message_digest
                        .as_ref()
                        .is_some_and(|expected| expected != &digest)
                    {
                        return Err(ToolError::new(
                            "Session message source changed; restart exact reading",
                        ));
                    }
                    if input.block_cursor.unwrap_or(0) > 0 && input.message_digest.is_none() {
                        return Err(ToolError::new(
                            "block continuation requires message_digest from the prior page",
                        ));
                    }
                    let block_cursor = input.block_cursor.unwrap_or(0);
                    let block_limit = input.block_limit.unwrap_or(16).clamp(1, 128);
                    let exact = exact_session_message_page(
                        &message,
                        block_cursor,
                        block_limit,
                        retrieval_scope,
                    )?;
                    return serialize_context_result(&exact)
                        .map_err(|error| ToolError::new(error.to_string()));
                }
                if matches!(
                    retrieval_scope,
                    ContextRetrieveScope::WorkspaceSessions | ContextRetrieveScope::RelatedSessions
                ) && query.is_none()
                {
                    return Err(ToolError::new(
                        "cross-session discovery requires a focused query",
                    ));
                }
                if input.before_sequence.is_some()
                    && (query.is_some()
                        || matches!(
                            retrieval_scope,
                            ContextRetrieveScope::WorkspaceSessions
                                | ContextRetrieveScope::RelatedSessions
                        ))
                {
                    return Err(ToolError::new(
                        "before_sequence applies to current/explicit sequential history only",
                    ));
                }
                let (scope, scope_name) = match retrieval_scope {
                    ContextRetrieveScope::Current => {
                        (session::SessionDiscoveryScope::Current, "current")
                    }
                    ContextRetrieveScope::ExplicitSession => {
                        (session::SessionDiscoveryScope::Explicit, "explicit_session")
                    }
                    ContextRetrieveScope::RelatedSessions => {
                        (session::SessionDiscoveryScope::Related, "related_sessions")
                    }
                    ContextRetrieveScope::WorkspaceSessions => (
                        session::SessionDiscoveryScope::Workspace,
                        "workspace_sessions",
                    ),
                };
                let scoped_ids = if matches!(
                    retrieval_scope,
                    ContextRetrieveScope::Current | ContextRetrieveScope::ExplicitSession
                ) {
                    vec![target_session_id.clone()]
                } else {
                    authorized_sessions.into_iter().collect()
                };
                let explicitly_authorized_session_count = scoped_ids.len();
                let page = history
                    .discover_context(
                        session::SessionDiscoveryFilter {
                            kind: session::SessionDiscoveryKind::Messages,
                            scope,
                            current_session_id: session_id.clone(),
                            authorized_session_ids: scoped_ids,
                            query: query.clone(),
                            before_sequence: input.before_sequence,
                        },
                        input.cursor.as_deref(),
                        limit,
                    )
                    .await
                    .map_err(|e| ToolError::new(e.to_string()))?;
                let next=page.next_cursor.as_ref().map(|cursor|compact_context_request(serde_json::json!({"source":"session_history","scope":scope_name,
                    "session_id":(retrieval_scope==ContextRetrieveScope::ExplicitSession).then_some(&target_session_id),"query":query,
                    "before_sequence":input.before_sequence,"limit":limit,"cursor":cursor})));
                serde_json::json!({"kind":"runtime.context_retrieval","source":"session_history","scope":scope_name,"status":"completed","query":query,
                    "explicitly_authorized_session_count":explicitly_authorized_session_count,
                    "target_session_id":matches!(retrieval_scope,ContextRetrieveScope::Current|ContextRetrieveScope::ExplicitSession).then_some(&target_session_id),
                    "selected":page.messages.iter().map(|message|serde_json::json!({
                        "message_id":message.stable_message_id,"session_id":message.session_id,"sequence":message.sequence,"role":message.role,
                        "created_at_ms":message.created_at_ms,"source_time":message.created_at_ms,"scope":format!("session:{}",message.session_id),
                        "preview":session_message_preview(&message.content_json,1200),"source_kind":"session_message",
                        "ref":format!("session://{}/messages/{}",message.session_id,message.stable_message_id),
                        "evidence_ref":format!("session://{}/messages/{}",message.session_id,message.sequence),
                        "revision":format!("{:x}",Sha256::digest(message.content_json.as_bytes())),"information_status":"persisted_message",
                        "read_request":session_message_read_request(message,&session_id)
                    })).collect::<Vec<_>>(),"selected_count":page.messages.len(),"next_cursor":page.next_cursor,"next_request":next,"truncated":next.is_some(),
                    "coverage":{"order":"session_id_then_sequence_desc","consistency":"first_page_creation_snapshot","complete":next.is_none()},
                    "authorization_basis":if target_session_id==session_id {"current_session"} else if explicitly_authorized {"durable_session_relation"} else {"same_workspace_and_actor"}
                })
            }
        };
        serialize_context_result(&value).map_err(|error| ToolError::new(error.to_string()))
    }
}

/// The unified read is exposed as `read_ref`. The guard must name that exact
/// tool: a stale `read` here sends every read into the MCP catch-all, which
/// rejects it with "invalid MCP tool name `read_ref`" - one live run lost a
/// read this way (L5 trace, line 393).
/// The refusal a single Agent-action call gets when it carries no original
/// owner's action capability.
///
/// This is an authorization fact about the call, not a routing fact: the call
/// may not act for the original owner, so the refusal names what is missing
/// and what the caller can do about it - replay the action under the original
/// owner, have that owner authorize it, or issue it on a non-delegated path.
/// It deliberately does not reuse the `read_ref` delegation refusal's
/// "call X directly" remedy, which belongs to a routing problem and would
/// point at the wrong next step here. The error is a refusal before any
/// effect: no capability is granted, nothing is dispatched, and the runtime
/// settles the call as refused instead of leaving it in flight. It must not be
/// an Unknown - that class claims the original effect may have committed and
/// keeps the tool_batch node Blocked, which ends the agent turn with "no
/// terminal turn result" (live_tool_evidence / live_one_team_execution on
/// 0.10.49, `state_inspect` called on its own).
pub(crate) fn single_call_capability_refusal(tool_name: &str) -> ToolError {
    ToolError::refused_before_effect(format!(
        "`{tool_name}` is an Agent action and this call carries no original owner's action \
         capability: replay the action under the original owner, have that owner authorize it, \
         or use a non-delegated path"
    ))
}

/// Merge the already-served notice into the envelope the read really produced.
///
/// The repeat carries the same persistent envelope as the first read - kind,
/// available, chunks, bytes and chunk_bytes are left exactly as the read
/// produced them - so the answer can still yield a body seal. Only two fields
/// are added.
fn merge_already_served_notice(output: &str, notice: String) -> Result<String, ToolError> {
    let mut value: serde_json::Value = serde_json::from_str(output)
        .map_err(|error| ToolError::new(format!("read answer is not JSON: {error}")))?;
    let Some(object) = value.as_object_mut() else {
        return Ok(output.to_string());
    };
    object.insert("already_served".to_string(), serde_json::Value::Bool(true));
    object.insert("notice".to_string(), serde_json::Value::String(notice));
    serde_json::to_string_pretty(&value).map_err(|error| ToolError::new(error.to_string()))
}

fn is_unified_read_tool(tool_name: &str) -> bool {
    tool_name == "read_ref"
}

/// Map one canonical reference to the existing authorized reader that owns it.
/// Pure and total: the facade cannot invent a second data path, so a new scheme
/// must be added here deliberately and routed through a reader that already
/// enforces authorization, revision fences, and durability.
///
/// A reference spelled `<scheme>:<id>` with one colon parses as `Bare`, because
/// `Address::parse` splits on `://`. Delegating it to `state_inspect` answers a
/// request for an artifact body with program guidance, and the caller cannot
/// tell the difference. Runtime emits exactly that spelling for a one-shot Task
/// deliverable and repeats it in a completion gap, so a model copying Runtime's
/// own text used to read the wrong thing in silence. Refuse it with the correct
/// spelling instead: an unambiguous scheme prefix with the wrong separator is a
/// mistake worth naming, while a legacy bare id (no colon at all) still routes
/// through the Program directory as before.
fn unified_read_delegation(reference: &str, cursor: Option<&str>) -> Result<(&'static str, serde_json::Value), String> {
    use harness_contract::refs::Address;
    let address = Address::parse(reference).map_err(|error| error.to_string())?;
    if let Address::Bare(bare) = &address {
        const DURABLE_SCHEMES: [&str; 6] =
            ["artifact", "tool", "session", "fact", "matrix", "memory"];
        if let Some((scheme, _)) = bare.split_once(':') {
            if DURABLE_SCHEMES.contains(&scheme) {
                return Err(format!(
                    "`{bare}` names a {scheme} reference but is missing the `://` separator; read it as `{scheme}://{}`",
                    bare.split_once(':').map(|(_, rest)| rest).unwrap_or(bare)
                ));
            }
        }
    }
    if let Some(input) = address.program_directory_inspect_input(cursor) {
        return Ok(("state_inspect", input));
    }
    let delegation = match address {
        Address::Tool(id) => (
            "evidence_retrieve",
            serde_json::json!({ "evidence_ref": format!("tool://{id}") }),
        ),
        Address::Artifact(id) => (
            "evidence_retrieve",
            serde_json::json!({ "evidence_ref": format!("artifact://{id}") }),
        ),
        Address::Session(id) => (
            "context_retrieve",
            serde_json::json!({ "source": "session_history", "session_id": id }),
        ),
        Address::Memory(id) => (
            "context_retrieve",
            serde_json::json!({ "source": "memory", "memory_id": id }),
        ),
        Address::Fact(id) => (
            "context_retrieve",
            serde_json::json!({ "source": "fact", "entry_ref": id }),
        ),
        Address::Matrix(id) => (
            "context_retrieve",
            serde_json::json!({ "source": "matrix", "entry_ref": id }),
        ),
        Address::Program(_) | Address::Task(_) | Address::Team(_) | Address::Agent(_)
        | Address::Topic(_) | Address::Issue(_) | Address::Criterion(_)
        | Address::Obligation(_) | Address::Review(_) | Address::Bare(_) => {
            return Err("reference is not a Program-directory target".into());
        }
        Address::File(_) | Address::Dir(_) | Address::Node { .. } => {
            return Err(
                "`read` resolves Runtime references (program/task/team/agent/topic/issue/criterion/obligation/review/tool/artifact/session/fact/matrix/memory). Use read_file, glob_search, or grep_search for file:// and dir:// content."
                    .to_string(),
            );
        }
    };
    Ok(delegation)
}

#[cfg(test)]
mod unified_read_tests {
    use super::{is_unified_read_tool, unified_read_delegation};

    #[test]
    fn routes_each_scheme_to_its_authorized_reader() {
        let (reader, value) = unified_read_delegation("task://task:abc", None).expect("task routes");
        assert_eq!(reader, "state_inspect");
        assert_eq!(value["entry_ref"], "task:abc");
        let (reader, value) = unified_read_delegation("task://task:abc", Some("next")).expect("task routes");
        assert_eq!(reader, "state_inspect");
        assert_eq!(value, serde_json::json!({"entry_ref":"task:abc", "page_cursor":"next"}));

        let (reader, value) =
            unified_read_delegation("tool://tool-raw-call_00_x-abc", None).expect("tool routes");
        assert_eq!(reader, "evidence_retrieve");
        assert_eq!(value["evidence_ref"], "tool://tool-raw-call_00_x-abc");

        let (reader, _) =
            unified_read_delegation("artifact://sha256:deadbeef", None).expect("artifact routes");
        assert_eq!(reader, "evidence_retrieve");

        let (reader, value) = unified_read_delegation("session://sess:1", None).expect("session routes");
        assert_eq!(reader, "context_retrieve");
        assert_eq!(value["source"], "session_history");

        // A legacy bare id still resolves through the Program directory.
        let (reader, value) = unified_read_delegation("task:abc", None).expect("bare routes");
        assert_eq!(reader, "state_inspect");
        assert_eq!(value["entry_ref"], "task:abc");
    }

    #[test]
    fn file_and_dir_content_redirect_to_the_workspace_tools() {
        assert!(unified_read_delegation("file://src/main.rs", None).is_err());
        assert!(unified_read_delegation("dir://crates", None).is_err());
        assert!(unified_read_delegation("node://g/n", None).is_err());
        assert!(unified_read_delegation("weird://x", None).is_err());
    }

    /// Runtime spells a one-shot Task deliverable `artifact:<24 hex>` and
    /// repeats that spelling in a completion gap. `Address::parse` turns it into
    /// `Bare`, which used to delegate to `state_inspect` and answer a request
    /// for an artifact body with program guidance. Refuse it and name the
    /// correct spelling so the mistake is visible instead of silent.
    #[test]
    fn a_single_colon_durable_scheme_is_refused_with_the_canonical_form() {
        for (wrong, scheme, id) in [
            (
                "artifact:62f88802633947c6e8de0251",
                "artifact",
                "62f88802633947c6e8de0251",
            ),
            (
                "tool:raw-chatcmpl-tool-94c9d8cd",
                "tool",
                "raw-chatcmpl-tool-94c9d8cd",
            ),
            ("session:sess:1", "session", "sess:1"),
            ("fact:42", "fact", "42"),
            ("matrix:7", "matrix", "7"),
            ("memory:9", "memory", "9"),
        ] {
            let error = unified_read_delegation(wrong, None)
                .expect_err("a durable scheme without `://` must not read silently");
            assert!(
                error.contains(&format!("{scheme}://{id}")),
                "expected the canonical spelling in the error, got: {error}"
            );
        }
    }

    /// A legacy bare id carries no scheme prefix at all, so the Program
    /// directory remains its reader. This is the behavior the guard must not
    /// disturb.
    #[test]
    fn a_legacy_bare_id_still_routes_to_the_program_directory() {
        let (reader, value) =
            unified_read_delegation("1890cf27e957ec7b95501c38", None).expect("bare routes");
        assert_eq!(reader, "state_inspect");
        assert_eq!(value["entry_ref"], "1890cf27e957ec7b95501c38");

        // A program-scoped key is not a durable evidence scheme either.
        let (reader, value) =
            unified_read_delegation("task:1890cf27e957ec7b95501c38", None).expect("task key routes");
        assert_eq!(reader, "state_inspect");
        assert_eq!(value["entry_ref"], "task:1890cf27e957ec7b95501c38");
    }

    /// The guard and the exposed name must stay one. A stale `read` sends every
    /// read into the MCP catch-all, which rejects it with
    /// "invalid MCP tool name `read_ref`".
    #[test]
    fn the_read_guard_matches_the_exposed_tool_name() {
        assert!(is_unified_read_tool("read_ref"));
        assert!(!is_unified_read_tool("read"));
    }
}

/// The outer message of a failed batch member: the generic wording plus the
/// member's own error, so a run reports the cause instead of the wrapper.
/// The member's error text is carried verbatim; nothing here interprets it.
pub(crate) fn batch_member_error_message(detail: &str, committed_members: &[usize]) -> String {
    if committed_members.is_empty() {
        return format!("original batch has committed or unresolved members: {detail}");
    }
    // A model that only learns "some member failed" re-issues the whole batch and
    // re-publishes work the owner already committed. Naming the committed indices
    // is the one fact that lets it continue from the right member instead.
    let listed = committed_members
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "original batch has committed member(s) [{listed}]; do not re-issue them. {detail}"
    )
}

#[cfg(test)]
mod batch_member_error_tests {
    use super::batch_member_error_message;

    /// The outer message must carry the member's own error: a run that only
    /// reports the wrapper hides the cause of the refusal.
    #[test]
    fn the_outer_message_carries_the_member_error() {
        let message = batch_member_error_message(
            "original_effect_admission_missing tool_use_id=call-1 effect_key=key-1",
            &[],
        );
        assert!(
            message.contains("original batch has committed or unresolved members"),
            "{message}"
        );
        assert!(
            message.contains("original_effect_admission_missing")
                && message.contains("tool_use_id=call-1"),
            "the member's own error must survive: {message}"
        );
    }

    /// A committed member that the message omits forces the model to re-issue the
    /// whole batch, which re-publishes work the owner already owns.
    #[test]
    fn the_outer_message_names_the_committed_member_indices() {
        let message = batch_member_error_message("member 2 refused", &[0, 1]);
        assert!(message.contains("[0, 1]"), "{message}");
        assert!(message.contains("do not re-issue"), "{message}");
        assert!(message.contains("member 2 refused"), "{message}");
    }

    /// With no committed member there is no index to name and no instruction to
    /// give, so the message keeps its original shape.
    #[test]
    fn the_outer_message_stays_generic_without_committed_members() {
        let message = batch_member_error_message("solo refusal", &[]);
        assert!(
            message == "original batch has committed or unresolved members: solo refusal",
            "{message}"
        );
    }

    /// A member error with no typed failure renders as its bare message, and
    /// the outer wrapper must still carry it. This is the shape the admission
    /// refusals take today.
    #[test]
    fn a_member_error_without_a_failure_keeps_its_message() {
        let member = runtime::ToolError::unknown(
            "original_effect_admission_missing tool_use_id=call-1 effect_key=key-1 attempt=2",
        );
        let message = batch_member_error_message(&member.to_string(), &[]);
        assert!(message.contains("original_effect_admission_missing"), "{message}");
        assert!(message.contains("tool_use_id=call-1"), "{message}");
        assert!(message.contains("attempt=2"), "{message}");
    }

    /// A member error carrying a typed failure renders through `Display` as
    /// the failure document, not as the bare message. The member's own text
    /// still has to survive the wrapper, otherwise a change to `Display`
    /// would silently drop the only actionable fact the run can report.
    #[test]
    fn a_member_error_with_a_failure_keeps_its_message() {
        let member = runtime::ToolError::from_failure(
            harness_contract::tool::ToolExecutionFailure::input_contract(
                "task_publish",
                "original_effect_admission_missing tool_use_id=call-2 effect_key=key-2",
                None,
                Vec::new(),
            ),
        );
        let message = batch_member_error_message(&member.to_string(), &[]);
        assert!(message.contains("original batch has committed or unresolved members"), "{message}");
        assert!(
            message.contains("original_effect_admission_missing")
                && message.contains("tool_use_id=call-2"),
            "the member's own error must survive the failure document: {message}"
        );
    }
}

#[cfg(test)]
mod single_call_refusal_tests {
    use super::single_call_capability_refusal;

    /// The refusal must be diagnosable and its remedy must be the right one:
    /// it names the Agent action, says the original owner's action capability
    /// is missing, offers the next steps that actually apply to an
    /// authorization fact, and does not borrow the routing remedy of the
    /// `read_ref` delegation refusal.
    #[test]
    fn single_call_capability_refusal_names_what_is_missing_and_the_next_step() {
        let refusal = single_call_capability_refusal("task_review").to_string();
        assert!(refusal.contains("task_review"), "{refusal}");
        assert!(
            refusal.contains("original owner's action capability"),
            "{refusal}"
        );
        assert!(
            refusal.contains("replay the action under the original owner"),
            "{refusal}"
        );
        assert!(refusal.contains("non-delegated path"), "{refusal}");
        assert!(
            !refusal.contains("directly"),
            "the routing remedy of the read_ref refusal must not be copied here: {refusal}"
        );
    }

    /// Nothing was dispatched, so nothing can have committed: the refusal must
    /// settle the call as refused (a terminal, model-visible refusal) instead of
    /// leaving it in flight. An `unknown` error keeps the tool_batch node
    /// Blocked with an uncertain completion, and the agent turn then ends with
    /// "execution graph produced no terminal turn result" (live_one_team_execution
    /// and live_tool_evidence on 0.10.49: `state_inspect` called on its own).
    #[test]
    fn single_call_capability_refusal_is_a_refusal_before_effect_not_an_unknown() {
        let refusal = single_call_capability_refusal("state_inspect");
        assert!(
            !refusal.is_unknown(),
            "an un-dispatched refusal must not stay unresolved: {refusal}"
        );
        assert!(
            refusal.is_refusal_before_effect(),
            "the runtime settles it as refused: {refusal}"
        );
    }
}
