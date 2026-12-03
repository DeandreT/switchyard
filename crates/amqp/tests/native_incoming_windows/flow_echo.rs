use super::*;

#[tokio::test(flavor = "current_thread")]
async fn session_and_receiving_echoes_report_current_frame_and_delivery_progress() {
    let mut f = Fixture::new(u32::MAX).await;
    let LinkEndpoint::Receiver(mut receiver) = f.accept_at(7, Role::Sender, 4096, 42).await else {
        panic!("receiving endpoint")
    };
    let message = Message::data(vec![7]);
    let bytes = encode_message(&message).unwrap();
    for (id, payload) in [(Some(9), &bytes[..1]), (None, &bytes[1..])] {
        write(
            &mut f.peer,
            1,
            Performative::Transfer(transfer(7, id, id.is_some())),
            payload.to_vec(),
        )
        .await;
    }

    let session = Flow {
        next_incoming_id: Some(0),
        incoming_window: 1999,
        next_outgoing_id: 1,
        outgoing_window: 1998,
        ..Flow::default()
    };
    let link = Flow {
        handle: Some(7),
        delivery_count: Some(43),
        available: Some(6),
        ..session.clone()
    };
    for (marker, request) in (101..).zip([&session, &link, &link]) {
        write(
            &mut f.peer,
            1,
            Performative::Flow(Flow {
                echo: true,
                ..(*request).clone()
            }),
            vec![],
        )
        .await;
        let (channel, reply) = read(&mut f.peer).await;
        assert_eq!(channel, 1);
        let Performative::Flow(reply) = reply else {
            panic!("echo response: {reply:?}");
        };
        assert_eq!(
            reply,
            Flow {
                next_incoming_id: Some(1),
                incoming_window: 2046,
                next_outgoing_id: 0,
                outgoing_window: 2048,
                handle: request.handle,
                delivery_count: request.handle.map(|_| 43),
                link_credit: request.handle.map(|_| 2047),
                ..Flow::default()
            }
        );
        // Account for exactly one response before requesting another.
        let _barrier = f.accept(marker, Role::Receiver, 1).await;
    }

    for update in [session, link] {
        write(&mut f.peer, 1, Performative::Flow(update), vec![]).await;
    }
    // This Attach follows both non-echo frames. Any extra reply would precede it.
    let _barrier = f.accept(104, Role::Receiver, 1).await;

    let delivery = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
    assert_eq!(delivery.message(), &message);
    f.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_session_acknowledgement_is_not_echoed() {
    let mut f = Fixture::new(23).await;
    write(
        &mut f.peer,
        1,
        Performative::Flow(Flow {
            next_incoming_id: Some(1), // server has sent zero Transfer frames
            incoming_window: 2048,
            next_outgoing_id: 23,
            outgoing_window: 2048,
            echo: true,
            ..Flow::default()
        }),
        vec![],
    )
    .await;
    // The existing native validation stops the connection on an impossible
    // acknowledgement, without making the bad update look accepted.
    let error = timeout(WAIT, read_frame(&mut f.peer))
        .await
        .unwrap()
        .expect_err("the invalid acknowledgement must not produce an echo");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    f.shutdown().await;
}
