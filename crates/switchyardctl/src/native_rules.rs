use std::{collections::HashSet, path::PathBuf};

use admin_api::{
    native_rules::{MAX_RULE_REPLY_BYTES, MAX_RULE_REQUEST_BYTES},
    wire::{self, subscription_rule_service_client::SubscriptionRuleServiceClient},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use clap::{Args, Subcommand};
use serde_json::json;
use sha2::{Digest, Sha256};
use tonic::{
    Code, Status,
    metadata::{Ascii, MetadataValue},
    transport::Channel,
};

use crate::native::{self, Connection, Output, Paging};

mod definition;

// JSON byte arrays and escaped strings can be larger than their protobuf form.
const MAX_DEFINITION_JSON_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Args)]
pub(crate) struct Commands {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Debug, Args)]
struct Scope {
    topic: String,
    subscription: String,
    /// Refuse if this is not the current subscription generation.
    #[arg(long)]
    expected_generation: Option<u64>,
}

impl Scope {
    fn wire(self, namespace: String) -> wire::RuleScope {
        wire::RuleScope {
            namespace,
            topic: self.topic,
            subscription: self.subscription,
            expected_generation: self.expected_generation,
        }
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    Create {
        #[command(flatten)]
        scope: Scope,
        name: String,
        /// JSON rule definition with one filter and an optional SQL action.
        #[arg(long)]
        definition_file: PathBuf,
    },
    Get {
        #[command(flatten)]
        scope: Scope,
        name: String,
    },
    List {
        #[command(flatten)]
        scope: Scope,
        #[command(flatten)]
        paging: Paging,
        /// Return one page and its base64 continuation instead of the whole list.
        #[arg(long)]
        single_page: bool,
    },
    Delete {
        #[command(flatten)]
        scope: Scope,
        name: String,
    },
}

impl Commands {
    pub(crate) fn run(self, connection: Connection) -> Result<(), String> {
        native::run_authenticated(
            connection,
            "command deadline exceeded; a submitted rule change may have completed",
            |channel, namespace, auth, mut output| async move {
                let mut client = SubscriptionRuleServiceClient::new(channel)
                    .max_decoding_message_size(MAX_RULE_REPLY_BYTES)
                    .max_encoding_message_size(MAX_RULE_REQUEST_BYTES);
                match self.command {
                    Command::Create {
                        scope,
                        name,
                        definition_file,
                    } => {
                        let bytes = native::read_bounded(
                            &definition_file,
                            MAX_DEFINITION_JSON_BYTES,
                            "rule definition",
                        )?;
                        let definition: definition::Definition = serde_json::from_slice(&bytes)
                            .map_err(|_| "invalid rule definition JSON")?;
                        let body = wire::CreateRuleRequest {
                            scope: Some(scope.wire(namespace)),
                            name,
                            filter: Some(definition.filter.into()),
                            sql_action: definition.sql_action,
                        };
                        let reply = client
                            .create_rule(native::request(body, &auth))
                            .await
                            .map_err(rpc_error)?
                            .into_inner();
                        let confirmation = (reply.generation != 0)
                            .then_some("server confirmed the rule was created");
                        output.render_mutation(confirmation, |out| {
                            append_json(out, &json!({"generation": reply.generation}))
                        })?;
                    }
                    Command::Get { scope, name } => {
                        let body = wire::GetRuleRequest {
                            scope: Some(scope.wire(namespace)),
                            name,
                        };
                        let rule = client
                            .get_rule(native::request(body, &auth))
                            .await
                            .map_err(rpc_error)?
                            .into_inner();
                        append_json(&mut output, &definition::json(rule)?)?;
                    }
                    Command::List {
                        scope,
                        paging,
                        single_page,
                    } => {
                        list(
                            &mut client,
                            &auth,
                            scope.wire(namespace),
                            paging,
                            single_page,
                            &mut output,
                        )
                        .await?;
                    }
                    Command::Delete { scope, name } => {
                        let body = wire::DeleteRuleRequest {
                            scope: Some(scope.wire(namespace)),
                            name,
                        };
                        let reply = client
                            .delete_rule(native::request(body, &auth))
                            .await
                            .map_err(rpc_error)?
                            .into_inner();
                        let confirmation = (reply.generation != 0)
                            .then_some("server confirmed the rule was deleted");
                        output.render_mutation(confirmation, |out| {
                            append_json(out, &json!({"generation": reply.generation}))
                        })?;
                    }
                }
                Ok(output)
            },
        )
    }
}

fn append_json(output: &mut Output, value: &serde_json::Value) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|_| "cannot encode rule output")?;
    output.append(&bytes)
}

async fn list(
    client: &mut SubscriptionRuleServiceClient<Channel>,
    auth: &MetadataValue<Ascii>,
    mut scope: wire::RuleScope,
    paging: Paging,
    single_page: bool,
    output: &mut Output,
) -> Result<(), String> {
    let mut cursor = match paging.continuation {
        Some(encoded) if encoded.len() <= native::MAX_CURSOR * 4 / 3 + 4 => Some(
            STANDARD
                .decode(encoded)
                .map_err(|_| "invalid base64 continuation")?,
        ),
        Some(_) => return Err("continuation exceeds byte limit".into()),
        None => None,
    };
    let mut seen = HashSet::new();
    if let Some(bytes) = &cursor {
        native::check_cursor(bytes)?;
        seen.insert(Sha256::digest(bytes));
    }
    let mut first = true;
    output.append(b"{\"rules\":[")?;
    for page_index in 0..paging.max_pages {
        let body = wire::ListRulesRequest {
            scope: Some(scope.clone()),
            page_size: paging.page_size,
            continuation: cursor,
        };
        let page = client
            .list_rules(native::request(body, auth))
            .await
            .map_err(rpc_error)?
            .into_inner();
        if page.generation == 0
            || scope
                .expected_generation
                .is_some_and(|generation| generation != page.generation)
            || page.rules.len() > paging.page_size as usize
            || page
                .rules
                .iter()
                .any(|rule| rule.generation != page.generation)
        {
            return Err("inconsistent rule page from server; no complete result emitted".into());
        }
        scope.expected_generation = Some(page.generation);
        for rule in page.rules {
            if !first {
                output.append(b",")?;
            }
            first = false;
            append_json(output, &definition::json(rule)?)?;
        }
        cursor = page.continuation;
        let Some(bytes) = &cursor else {
            return output.append(
                format!(
                    "],\"generation\":{},\"continuation\":null}}",
                    page.generation
                )
                .as_bytes(),
            );
        };
        native::check_cursor(bytes)?;
        if !seen.insert(Sha256::digest(bytes)) {
            return Err("continuation cycle detected; no complete result emitted".into());
        }
        if single_page {
            let continuation = STANDARD.encode(bytes);
            return output.append(
                format!(
                    "],\"generation\":{},\"continuation\":\"{continuation}\"}}",
                    page.generation
                )
                .as_bytes(),
            );
        }
        if page_index + 1 == paging.max_pages {
            return Err("page budget exhausted; no complete result emitted".into());
        }
    }
    Err("invalid page budget".into())
}

fn rpc_error(status: Status) -> String {
    let hint = match status.code() {
        Code::Unauthenticated => "credential rejected; check token file and expiry",
        Code::PermissionDenied => "namespace-root Manage permission required",
        Code::AlreadyExists => "rule already exists",
        Code::NotFound => "subscription or rule not found",
        Code::InvalidArgument => "invalid rule scope, definition or continuation",
        Code::Unimplemented => "operation unsupported by the selected owner",
        Code::FailedPrecondition => "server precondition refused the operation",
        Code::DeadlineExceeded | Code::Internal => {
            "rule operation did not complete normally; do not automatically resubmit a mutation"
        }
        Code::ResourceExhausted => "server capacity or rule limit reached",
        _ => "server could not complete the rule operation",
    };
    format!("{}: {hint}", status.code())
}
