use super::*;

fn isolated(durable: bool, limit: NonZeroU64) -> Result<(TopicLedger, Option<tempfile::TempDir>)> {
    let namespace = NamespaceName::new("tenant")?;
    let topic = EntityPath::new("orders")?;
    if durable {
        let directory = tempfile::tempdir()?;
        let ledger =
            TopicLedger::create_fjall_with_limit(directory.path(), namespace, topic, Some(limit))?;
        Ok((ledger, Some(directory)))
    } else {
        Ok((
            TopicLedger::memory_with_limit(namespace, topic, Some(limit))?,
            None,
        ))
    }
}

fn refused(outcome: std::result::Result<O, TopicLedgerError>, limit: NonZeroU64, bytes: u64) {
    assert!(
        matches!(outcome, Err(TopicLedgerError::QuotaExceeded { limit_bytes, required_bytes })
            if limit_bytes == limit.get() && required_bytes == bytes),
        "{outcome:?}"
    );
}

fn action_topology(ledger: &mut TopicLedger) -> Result<(EntityPath, EntityPath)> {
    topic(ledger, false)?;
    let ordinary = child(ledger, "ordinary", SubscriptionConfig::default())?;
    let rewritten = child(ledger, "rewritten", SubscriptionConfig::default())?;
    run(
        ledger,
        &rewritten,
        3,
        C::DeleteRule {
            name: RuleName::new(DEFAULT_RULE_NAME)?,
        },
    )?;
    run(
        ledger,
        &rewritten,
        3,
        C::CreateRuleWithAction {
            name: RuleName::new("mark")?,
            filter: RuleFilter::True,
            action: SqlRuleAction::new("SET user.flag = 'action-overlaid-content'"),
        },
    )?;
    Ok((ordinary, rewritten))
}

fn amqp() -> C {
    C::SendContent {
        content: MessageContent::Amqp(vec![0, 0x53, 0x75, 0xa0, 1, b'x']),
    }
}

fn exact_action_limit(durable: bool) -> Result {
    let (mut calibration, _) = ledger(false)?;
    let (ordinary, rewritten) = action_topology(&mut calibration)?;
    let parent = calibration.owner.topic.clone();
    run(&mut calibration, &parent, 4, amqp())?;
    let groups = oracle(&calibration)?;
    assert_eq!(groups.len(), 2);
    let bytes = groups.values().sum::<u64>();
    let limit = NonZeroU64::new(bytes).unwrap();
    let before = messages_at(&calibration, &ordinary)?;
    let after = messages_at(&calibration, &rewritten)?;
    assert!(codec::message::encode(&after[0])?.len() > codec::message::encode(&before[0])?.len());

    // The batch would fit before the action rewrite. One byte short of the
    // actual rewritten plan must refuse the whole ordered fan-out.
    let short = NonZeroU64::new(bytes - 1).unwrap();
    let (mut bounded, _directory) = isolated(durable, short)?;
    action_topology(&mut bounded)?;
    let before = bounded.snapshot()?;
    refused(run(&mut bounded, &parent, 4, amqp()), short, bytes);
    assert_eq!(bounded.snapshot()?, before);
    assert!(oracle(&bounded)?.is_empty());

    let (mut exact, directory) = isolated(durable, limit)?;
    action_topology(&mut exact)?;
    run(&mut exact, &parent, 4, amqp())?;
    assert_eq!(oracle(&exact)?, groups);
    let before = exact.snapshot()?;
    let raw = exact.store.get(&exact.owner.usage_key())?.unwrap();
    assert!(TopicUsage::decode(&exact.owner, &raw).is_err());
    if let Some(directory) = &directory {
        let namespace = exact.owner.namespace.clone();
        drop(exact);
        exact = TopicLedger::reopen_fjall(directory.path(), namespace, parent.clone())?;
        assert_eq!(exact.snapshot()?, before);
        assert_eq!(exact.max_size_bytes(), Some(limit));
    }
    assert!(matches!(
        run(&mut exact, &parent, 5, amqp()),
        Err(TopicLedgerError::QuotaExceeded { .. })
    ));
    assert_eq!(exact.snapshot()?, before);
    assert!(matches!(
        run(&mut exact, &ordinary, 5, receive(ReceiveMode::PeekLock)),
        Err(TopicLedgerError::QuotaExceeded { .. })
    ));
    assert_eq!(exact.snapshot()?, before);
    let O::Received(Some(_)) = run(
        &mut exact,
        &ordinary,
        5,
        receive(ReceiveMode::ReceiveAndDelete),
    )?
    else {
        panic!("shrinking transitions must still make progress at the limit");
    };
    assert_eq!(oracle(&exact)?.len(), 1);
    let usage = exact.usage()?;
    let impossible = NonZeroU64::new(usage.bytes() - 1).unwrap();
    let key = exact.owner.usage_key();
    let encoded = usage.encode_profile(&exact.owner, Some(impossible));
    seed(&mut exact, WriteBatch::default().put(key, encoded))?;
    let corrupt = exact.snapshot()?;
    if let Some(directory) = directory {
        let namespace = exact.owner.namespace.clone();
        drop(exact);
        assert!(TopicLedger::reopen_fjall(directory.path(), namespace, parent).is_err());
        assert_eq!(
            TopicChargeFjallStore::open(directory.path())?.snapshot()?,
            corrupt
        );
    } else {
        assert!(recovery::validate(corrupt.clone(), exact.owner.clone()).is_err());
        assert_eq!(exact.snapshot()?, corrupt);
    }
    Ok(())
}

#[test]
fn memory_finite_limit_counts_actual_action_overlays_and_all_copies() -> Result {
    exact_action_limit(false)
}

#[test]
fn fjall_finite_limit_counts_actual_action_overlays_and_survives_reopen() -> Result {
    exact_action_limit(true)
}

fn full_due_plan(durable: bool) -> Result {
    let (mut calibration, _) = ledger(false)?;
    topic(&mut calibration, false)?;
    let first = child(&mut calibration, "s0000", SubscriptionConfig::default())?;
    seed_topology(&mut calibration, &first)?;
    let parent = calibration.owner.topic.clone();
    let scheduled = raw("scheduled", Some(20), Some(100));
    let placeholder = sequence(run(&mut calibration, &parent, 3, scheduled.clone())?);
    let placeholder_rows = oracle(&calibration)?;
    assert_eq!(placeholder_rows.len(), 1);
    let limit = NonZeroU64::new(placeholder_rows.values().sum()).unwrap();
    run(&mut calibration, &parent, 20, C::ActivateScheduled)?;
    let planned = oracle(&calibration)?;
    assert_eq!(planned.len(), MAX_TOPIC_SUBSCRIPTIONS);
    let bytes = planned.values().sum::<u64>();
    assert!(bytes > limit.get());

    let (mut bounded, _directory) = isolated(durable, limit)?;
    topic(&mut bounded, false)?;
    child(&mut bounded, "s0000", SubscriptionConfig::default())?;
    seed_topology(&mut bounded, &first)?;
    assert_eq!(
        sequence(run(&mut bounded, &parent, 3, scheduled)?),
        placeholder
    );
    assert_eq!(oracle(&bounded)?, placeholder_rows);
    let before = bounded.snapshot()?;
    for _ in 0..2 {
        refused(
            run(&mut bounded, &parent, 20, C::ActivateScheduled),
            limit,
            bytes,
        );
        assert_eq!(bounded.snapshot()?, before);
    }
    // A refusal keeps the placeholder and its authority. Cancellation can
    // still reclaim the entire limit.
    run(
        &mut bounded,
        &parent,
        20,
        C::CancelScheduled {
            sequences: vec![placeholder],
        },
    )?;
    assert!(oracle(&bounded)?.is_empty());
    Ok(())
}

#[test]
fn memory_finite_due_schedule_refuses_actual_two_thousand_child_plan() -> Result {
    full_due_plan(false)
}

#[test]
fn fjall_finite_due_schedule_refuses_actual_two_thousand_child_plan() -> Result {
    full_due_plan(true)
}

#[test]
fn competing_finite_proposals_serialize_deterministically_across_backends() -> Result {
    let (mut calibration, _) = ledger(false)?;
    topic(&mut calibration, false)?;
    let parent = calibration.owner.topic.clone();
    child(&mut calibration, "child", SubscriptionConfig::default())?;
    run(&mut calibration, &parent, 4, raw("first", None, None))?;
    let limit = NonZeroU64::new(oracle(&calibration)?.values().sum()).unwrap();
    let (mut memory, _) = isolated(false, limit)?;
    let (mut fjall, _directory) = isolated(true, limit)?;
    let n = memory.owner.namespace.clone();
    for store in [&mut memory, &mut fjall] {
        topic(store, false)?;
        child(store, "child", SubscriptionConfig::default())?;
    }
    let batch = ["first", "other"].map(|id| {
        Command::new(
            n.clone(),
            parent.clone(),
            Timestamp::from_millis(4),
            raw(id, None, None),
        )
    });
    for proposal in &batch {
        let left = memory.apply(proposal).map_err(|error| error.to_string());
        let right = fjall.apply(proposal).map_err(|error| error.to_string());
        assert_eq!(left, right);
        assert_eq!(memory.snapshot()?, fjall.snapshot()?);
        assert_eq!(left.is_ok(), proposal == &batch[0]);
    }
    assert_eq!(oracle(&memory)?.len(), 1);
    assert_eq!(oracle(&fjall)?.len(), 1);
    Ok(())
}
