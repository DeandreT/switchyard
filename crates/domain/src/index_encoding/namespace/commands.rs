//! Only standalone commands borrow the catalog mutably for publication.

use super::{NamespaceCatalog, Queue, selection::Source};
use crate::{
    BrokerError, Command, CommandKind, CommandOutcome, DEAD_LETTER_QUEUE_SUFFIX, EntityPath,
    QueueConfig, QueueConfigUpdate, Timestamp,
    indexed::queue::{Change, prepare_standalone},
};

#[derive(Debug, thiserror::Error)]
pub enum QueueCommandError {
    #[error(transparent)]
    Domain(#[from] BrokerError),
    #[error(transparent)]
    Catalog(#[from] storage::encryption::Error),
}

pub fn create_queue(
    catalog: &mut NamespaceCatalog,
    owner: EntityPath,
    issued_at: Timestamp,
    config: QueueConfig,
) -> Result<CommandOutcome, QueueCommandError> {
    apply(
        catalog,
        owner,
        issued_at,
        CommandKind::CreateQueue { config },
    )
}

pub fn update_queue(
    catalog: &mut NamespaceCatalog,
    owner: EntityPath,
    issued_at: Timestamp,
    update: QueueConfigUpdate,
) -> Result<CommandOutcome, QueueCommandError> {
    apply(
        catalog,
        owner,
        issued_at,
        CommandKind::UpdateQueue { update },
    )
}

fn apply(
    catalog: &mut NamespaceCatalog,
    owner: EntityPath,
    issued_at: Timestamp,
    kind: CommandKind,
) -> Result<CommandOutcome, QueueCommandError> {
    let command = Command::new(
        catalog.writable_namespace()?.clone(),
        owner,
        issued_at,
        kind,
    );
    // A reserved DLQ command still preflights its parent before rejection.
    let owner = command
        .entity
        .as_str()
        .strip_suffix(DEAD_LETTER_QUEUE_SUFFIX)
        .and_then(|path| EntityPath::new(path).ok())
        .unwrap_or_else(|| command.entity.clone());
    let source = Source::Standalone(catalog);
    let (outcome, effect) =
        prepare_standalone(&command, &owner, source.select(&owner), source.clock())?;
    let Some(effect) = effect else {
        return Ok(outcome);
    };
    match effect.change {
        Change::Update { parent, .. } => {
            catalog.replace_config(&effect.owner, effect.generation, parent, effect.clock)?
        }
        Change::Create { parent, .. } => catalog.insert(
            effect.owner,
            Queue {
                generation: effect.generation,
                config: parent,
                counters: Default::default(),
                shadow_counters: Default::default(),
            },
            effect.clock,
        )?,
    }
    Ok(outcome)
}
