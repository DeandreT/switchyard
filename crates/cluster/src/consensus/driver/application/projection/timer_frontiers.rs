//! One applied image, never a minimum assembled from different Raft positions.
use domain::{EntityPath, NamespaceName, StateMachine, keys};
use storage::StateStore;
use tokio::time::Instant;

use super::Policy;
use crate::consensus::driver::primary::{TimerFamily as Family, TimerFrontier as Frontier};

// One ordinary timer page per catalog, including the worker's lookahead.
// Observe at most one key per index; stop between reads at the turn deadline.
const CATALOG_BOUND: usize = crate::consensus::driver::primary::MAX_TIMER_ENTITY_PAGE - 1;

impl Policy {
    pub fn timer_frontiers(&self, ns: &NamespaceName, until: Instant) -> [Frontier; 7] {
        let Self::Committed(p) = self else {
            return [Frontier::Unknown; 7];
        };
        observe(&StateMachine::new(p.hub.observation(until)), ns, until)
    }
}

fn observe(
    machine: &StateMachine<impl StateStore>,
    ns: &NamespaceName,
    until: Instant,
) -> [Frontier; 7] {
    let topics = (Instant::now() < until)
        .then(|| machine.topics(CATALOG_BOUND + 1).ok())
        .flatten();
    let queues = (Instant::now() < until)
        .then(|| machine.queues(CATALOG_BOUND + 1).ok())
        .flatten();
    Family::ALL.map(|family| {
        let rows = match family {
            Family::TopicActivation | Family::TopicHistory => &topics,
            _ => &queues,
        };
        rows.as_ref()
            .and_then(|rows| first(machine.store(), ns, rows, family, until))
            .filter(|_| Instant::now() < until)
            .unwrap_or(Frontier::Unknown)
    })
}

fn first(
    store: &impl StateStore,
    ns: &NamespaceName,
    rows: &[(NamespaceName, EntityPath)],
    family: Family,
    until: Instant,
) -> Option<Frontier> {
    if rows.len() > CATALOG_BOUND {
        return None;
    }
    let mut oldest = Frontier::Empty;
    for (owner, entity) in rows {
        if owner != ns || Instant::now() >= until {
            return None;
        }
        let prefix = match family {
            Family::QueueActivation if entity.is_dead_letter_queue() => continue,
            Family::QueueActivation | Family::TopicActivation => keys::scheduled_prefix(ns, entity),
            Family::QueueHistory | Family::TopicHistory => {
                keys::duplicate_expiry_prefix(ns, entity)
            }
            Family::Locks => keys::lock_prefix(ns, entity),
            Family::Messages => keys::expiry_prefix(ns, entity),
            Family::Sessions => keys::session_lock_prefix(ns, entity),
        };
        let Some((key, _)) = store.scan_prefix(&prefix, 1).ok()?.pop() else {
            continue;
        };
        let deadline = match family {
            Family::QueueHistory | Family::TopicHistory => {
                keys::duplicate_expiry_parts(&prefix, &key)?.0
            }
            Family::Sessions => keys::session_lock_parts(&prefix, &key)?.0,
            _ if key.len() == prefix.len() + 16 => keys::trailing_deadline(&key)?.0,
            _ => return None,
        };
        oldest = Frontier::First(match oldest {
            Frontier::First(previous) => previous.min(deadline),
            _ => deadline,
        });
    }
    Some(oldest)
}

#[cfg(test)]
mod tests {
    use domain::{SequenceNumber, SessionId, Timestamp};
    use storage::{MemoryStore, WriteBatch};

    use super::*;

    #[test]
    fn full_catalog_page_includes_last_index_but_lookahead_precludes_a_minimum() {
        let ns = NamespaceName::new("tenant").unwrap();
        let machine = StateMachine::new(MemoryStore::default());
        let mut batch = WriteBatch::default();
        for i in 0..CATALOG_BOUND {
            let path = EntityPath::new(format!("row-{i:04}")).unwrap();
            batch = batch
                .put(keys::queue_config(&ns, &path), vec![])
                .put(keys::topic_config(&ns, &path), vec![]);
            if i + 1 == CATALOG_BOUND {
                batch = batch.put(
                    keys::scheduled(
                        &ns,
                        &path,
                        Timestamp::from_millis(17),
                        SequenceNumber::new(1),
                    ),
                    vec![],
                );
            }
        }
        machine.store().apply(batch).unwrap();
        let until = Instant::now() + std::time::Duration::from_secs(10);
        let exact = observe(&machine, &ns, until);
        for family in [Family::TopicActivation, Family::QueueActivation] {
            assert_eq!(
                exact[family as usize],
                Frontier::First(Timestamp::from_millis(17))
            );
        }
        let extra = EntityPath::new("z").unwrap();
        machine
            .store()
            .apply(WriteBatch::default().put(keys::queue_config(&ns, &extra), vec![]))
            .unwrap();
        let excess = observe(&machine, &ns, until);
        assert_eq!(excess[..2], exact[..2]);
        assert_eq!(excess[2..], [Frontier::Unknown; 5]);
        machine
            .store()
            .apply(WriteBatch::default().put(keys::topic_config(&ns, &extra), vec![]))
            .unwrap();
        assert_eq!(observe(&machine, &ns, until), [Frontier::Unknown; 7]);
        assert_eq!(
            observe(
                &StateMachine::new(MemoryStore::default()),
                &ns,
                Instant::now()
            ),
            [Frontier::Unknown; 7]
        );
    }

    #[test]
    fn each_index_uses_its_own_deadline_across_entities_or_reports_unknown() {
        let ns = NamespaceName::new("tenant").unwrap();
        let rows = ["a", "b"].map(|name| (ns.clone(), EntityPath::new(name).unwrap()));
        let store = MemoryStore::default();
        let sequence = SequenceNumber::new(1);
        let session = SessionId::new("session").unwrap();
        let until = Instant::now() + std::time::Duration::from_secs(10);
        for family in Family::ALL {
            assert_eq!(
                first(&store, &ns, &rows, family, until),
                Some(Frontier::Empty)
            );
        }
        for ((_, path), base) in rows.iter().zip([100_u64, 10]) {
            let time = |offset: u64| Timestamp::from_millis(base + offset);
            store
                .apply(
                    WriteBatch::default()
                        .put(keys::scheduled(&ns, path, time(1), sequence), vec![])
                        .put(
                            keys::duplicate_expiry(&ns, path, time(2), "message"),
                            vec![],
                        )
                        .put(keys::lock(&ns, path, time(3), sequence), vec![])
                        .put(keys::expiry(&ns, path, time(4), sequence), vec![])
                        .put(keys::session_lock(&ns, path, time(5), &session), vec![]),
                )
                .unwrap();
        }
        for (family, millis) in Family::ALL.into_iter().zip([11, 12, 11, 12, 13, 14, 15]) {
            assert_eq!(
                first(&store, &ns, &rows, family, until),
                Some(Frontier::First(Timestamp::from_millis(millis)))
            );
        }
        store
            .apply(WriteBatch::default().put(keys::expiry_prefix(&ns, &rows[0].1), vec![]))
            .unwrap();
        assert_eq!(first(&store, &ns, &rows, Family::Messages, until), None);
    }
}
