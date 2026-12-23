use super::*;
use tokio::net::TcpListener;
use tokio::time::timeout;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);
const LEGACY_FRAME: [u8; 17] = [
    0, 0, 0, 8, b'1', 0xe3, 0x06, 0x92, 0x83, b'2', b'3', b'4', b'5', b'6', b'7', b'8', b'9',
];

async fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
    (client.unwrap(), server.unwrap().0)
}

async fn event(inbound: &mut Inbound) -> InboundEvent {
    timeout(TEST_TIMEOUT, inbound.recv())
        .await
        .unwrap()
        .unwrap()
}

#[test]
fn registration_outside_ambient_runtime_uses_the_injected_handle() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (mut client, established) = runtime.block_on(tcp_pair());
    let (transport, mut inbound) =
        Transport::new(runtime.handle().clone(), TransportConfig::default()).unwrap();
    let connection = transport.register(established).unwrap();
    let sender = transport.sender();
    let id = connection.id();
    sender
        .try_send(
            id,
            Frame {
                kind: b'1',
                body: b"23456789".to_vec(),
            },
        )
        .unwrap();

    runtime.block_on(async {
        assert!(matches!(event(&mut inbound).await, InboundEvent::Registered { id: issued } if issued == id));
        let mut packet = [0; LEGACY_FRAME.len()];
        timeout(TEST_TIMEOUT, client.read_exact(&mut packet)).await.unwrap().unwrap();
        assert_eq!(packet, LEGACY_FRAME);

        client.write_all(&LEGACY_FRAME).await.unwrap();
        drop(client);
        let InboundEvent::Message(message) = event(&mut inbound).await else {
            panic!("expected the complete frame before its disconnect");
        };
        assert_eq!(message.connection_id(), id);
        assert_eq!(message.into_frame(), Frame { kind: b'1', body: b"23456789".to_vec() });
        assert!(matches!(event(&mut inbound).await, InboundEvent::Closed { id: closed, reason: CloseReason::RemoteEof } if closed == id));
        assert_eq!(connection.closed().await, CloseReason::RemoteEof);

        transport.shutdown().await.unwrap();
        assert!(timeout(TEST_TIMEOUT, inbound.recv()).await.unwrap().is_none());
        assert_eq!(sender.try_send_body(id, 1, vec![]), Err(SendError::Closed));
    });
}

#[tokio::test]
async fn saturated_ingress_preserves_close_without_waiting_for_the_consumer() {
    let config = TransportConfig {
        max_connections: 1,
        max_frame_bytes: 8,
        inbound_frames: 1,
        inbound_bytes: LEGACY_FRAME.len(),
        ..TransportConfig::default()
    };
    let (transport, mut inbound) = Transport::new(Handle::current(), config).unwrap();
    let (mut client, established) = tcp_pair().await;
    let connection = transport.register(established).unwrap();
    let id = connection.id();
    client.write_all(&LEGACY_FRAME).await.unwrap();
    client.write_all(&LEGACY_FRAME).await.unwrap();
    timeout(TEST_TIMEOUT, async {
        while inbound.receiver.len() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    timeout(TEST_TIMEOUT, transport.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Registered { id: registered } if registered == id)
    );
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Message(frame) if frame.connection_id() == id)
    );
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Closed { id: closed, reason: CloseReason::Shutdown } if closed == id)
    );
    assert!(inbound.recv().await.is_none());
}

#[tokio::test]
async fn closed_event_reclaims_the_slot_and_new_mounts_use_fresh_ids() {
    let config = TransportConfig {
        max_connections: 1,
        ..TransportConfig::default()
    };
    let (transport, mut inbound) = Transport::new(Handle::current(), config).unwrap();
    let (_client, established) = tcp_pair().await;
    let first = transport.register(established).unwrap();
    let sender = transport.sender();
    assert!(sender.disconnect(first.id()));
    assert_eq!(
        timeout(TEST_TIMEOUT, first.closed()).await.unwrap(),
        CloseReason::Disconnected
    );
    let (_unused, established) = tcp_pair().await;
    assert!(matches!(
        transport.register(established),
        Err(RegisterError::AtCapacity)
    ));
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Registered { id } if id == first.id())
    );
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Closed { id, .. } if id == first.id())
    );

    let (other, mut other_inbound) =
        Transport::new(Handle::current(), TransportConfig::default()).unwrap();
    let (mut remote, established) = tcp_pair().await;
    let second = other.register(established).unwrap();
    assert_ne!(first.id(), second.id());
    transport.shutdown().await.unwrap();
    assert_eq!(
        other
            .sender()
            .try_send_body(first.id(), b'1', b"23456789".to_vec()),
        Err(SendError::UnknownConnection)
    );
    other
        .sender()
        .try_send_body(second.id(), b'1', b"23456789".to_vec())
        .unwrap();
    let mut packet = [0; LEGACY_FRAME.len()];
    timeout(TEST_TIMEOUT, remote.read_exact(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(packet, LEGACY_FRAME);
    other.shutdown().await.unwrap();
    assert!(
        matches!(event(&mut other_inbound).await, InboundEvent::Registered { id } if id == second.id())
    );
}

#[tokio::test]
async fn outbound_broadcast_shares_payload_and_charges_each_recipient() {
    let config = TransportConfig {
        max_frame_bytes: 8,
        outbound_frames: 8,
        peer_outbound_frames: 1,
        outbound_bytes: 2 * LEGACY_FRAME.len(),
        ..TransportConfig::default()
    };
    let (transport, _inbound) = Transport::new(Handle::current(), config).unwrap();
    let (mut first_remote, first_tcp) = tcp_pair().await;
    let (mut second_remote, second_tcp) = tcp_pair().await;
    let first = transport.register(first_tcp).unwrap();
    let second = transport.register(second_tcp).unwrap();
    let sender = transport.sender();
    let shared: Arc<[u8]> = Arc::from(b"23456789".as_slice());
    sender
        .try_send_body(first.id(), b'1', shared.clone())
        .unwrap();
    assert_eq!(
        sender.try_send_body(first.id(), b'1', shared.clone()),
        Err(SendError::Full)
    );
    sender
        .try_send_body(second.id(), b'1', shared.clone())
        .unwrap();
    assert_eq!(Arc::strong_count(&shared), 3);
    let budget = sender.state.outbound.try_acquire(FRAME_HEADER_SIZE as u32);
    assert!(
        budget.is_none(),
        "the global byte budget includes both recipients"
    );

    for remote in [&mut first_remote, &mut second_remote] {
        let mut packet = [0; LEGACY_FRAME.len()];
        timeout(TEST_TIMEOUT, remote.read_exact(&mut packet))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(packet, LEGACY_FRAME);
    }
    transport.shutdown().await.unwrap();
    assert_eq!(Arc::strong_count(&shared), 1);
}

#[tokio::test]
async fn malformed_length_and_checksum_close_the_connection() {
    let config = TransportConfig {
        max_frame_bytes: 8,
        ..TransportConfig::default()
    };
    let (transport, mut inbound) = Transport::new(Handle::current(), config).unwrap();
    let mut invalid_length = LEGACY_FRAME;
    invalid_length[3] = 9;
    let mut invalid_checksum = LEGACY_FRAME;
    invalid_checksum[5] ^= 1;
    for (packet, reason) in [
        (
            &invalid_length[..FRAME_HEADER_SIZE],
            CloseReason::InvalidFrameLength,
        ),
        (invalid_checksum.as_slice(), CloseReason::InvalidChecksum),
    ] {
        let (mut client, established) = tcp_pair().await;
        let id = transport.register(established).unwrap().id();
        client.write_all(packet).await.unwrap();
        assert!(
            matches!(event(&mut inbound).await, InboundEvent::Registered { id: opened } if opened == id)
        );
        assert!(
            matches!(event(&mut inbound).await, InboundEvent::Closed { id: closed, reason: actual } if closed == id && actual == reason)
        );
    }
    transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_deadline_releases_queued_credit_after_a_partial_write() {
    let (mut writer, _unread) = tokio::io::duplex(1);
    let budget = Budget::new(2, 2 * LEGACY_FRAME.len());
    let (send, receive) = mpsc::unbounded_channel();
    send.send(QueuedOutbound {
        kind: b'1',
        length: 8,
        body: Box::new(b"23456789".to_vec()),
        _mount_credit: budget.try_acquire(LEGACY_FRAME.len() as u32).unwrap(),
        _peer_credit: budget.try_acquire(LEGACY_FRAME.len() as u32).unwrap(),
    })
    .unwrap();
    assert_eq!(
        write_frames(&mut writer, receive, Duration::from_millis(10)).await,
        CloseReason::WriteTimeout
    );
    assert!(budget.try_acquire(LEGACY_FRAME.len() as u32).is_some());
}

#[tokio::test]
async fn partial_body_expires_and_releases_the_last_ingress_credit() {
    let config = TransportConfig {
        max_frame_bytes: 8,
        inbound_frames: 1,
        inbound_bytes: LEGACY_FRAME.len(),
        read_timeout: Duration::from_millis(20),
        ..TransportConfig::default()
    };
    let (transport, mut inbound) = Transport::new(Handle::current(), config).unwrap();
    let (mut first_remote, first_tcp) = tcp_pair().await;
    let first = transport.register(first_tcp).unwrap();
    first_remote
        .write_all(&LEGACY_FRAME[..FRAME_HEADER_SIZE])
        .await
        .unwrap();
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Registered { id } if id == first.id())
    );
    assert_eq!(
        timeout(TEST_TIMEOUT, first.closed()).await.unwrap(),
        CloseReason::ReadTimeout,
    );
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Closed { id, reason: CloseReason::ReadTimeout } if id == first.id())
    );

    let (mut next_remote, next_tcp) = tcp_pair().await;
    let next = transport.register(next_tcp).unwrap();
    next_remote.write_all(&LEGACY_FRAME).await.unwrap();
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Registered { id } if id == next.id())
    );
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Message(frame) if frame.connection_id() == next.id())
    );
    transport.shutdown().await.unwrap();
}

#[tokio::test]
async fn selected_control_frames_keep_their_credit_when_ordinary_credit_is_held() {
    let config = TransportConfig {
        inbound_frames: 1,
        peer_inbound_frames: 1,
        ..TransportConfig::default()
    };
    let (transport, mut inbound) =
        Transport::with_control_frames(Handle::current(), config, &[19], 0).unwrap();
    let (mut client, established) = tcp_pair().await;
    let mut bound = None;
    let connection = transport
        .register_with(established, |id| bound = Some(id))
        .unwrap();
    assert_eq!(bound, Some(connection.id()));
    assert!(
        matches!(event(&mut inbound).await, InboundEvent::Registered { id } if id == bound.unwrap())
    );
    client.write_all(&LEGACY_FRAME).await.unwrap();
    let InboundEvent::Message(ordinary) = event(&mut inbound).await else {
        panic!("expected an ordinary transport frame");
    };
    let (frame, ordinary_credit) = ordinary.into_parts();
    assert_eq!(frame.body, b"23456789");

    crate::write_frame(&mut client, 19, &[]).await.unwrap();
    let InboundEvent::Message(control) = event(&mut inbound).await else {
        panic!("expected a control frame while ordinary credit is held");
    };
    assert_eq!(control.frame().kind, 19);
    assert!(control.frame().body.is_empty());
    transport.shutdown().await.unwrap();
    assert!(matches!(
        event(&mut inbound).await,
        InboundEvent::Closed { .. }
    ));
    drop(ordinary_credit);
}
