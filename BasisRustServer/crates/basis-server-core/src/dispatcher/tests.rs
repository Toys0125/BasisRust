use super::*;

#[tokio::test]
async fn reliable_ordered_handlers_wait_for_the_previous_handler() {
    let mut queue = OrderedHandlerQueue::<u8>::default();
    let lane = (17, 3, 1);
    for event in [1, 2, 3] {
        queue.enqueue(lane, event);
    }
    queue.enqueue((17, 4, 1), 4); // Independent channel.
    queue.enqueue((18, 3, 1), 5); // Independent peer.
    queue.enqueue((17, 3, 2), 6); // Replacement incarnation.
    let workers = Arc::new(Semaphore::new(2));
    let mut handlers = tokio::task::JoinSet::new();
    let mut keys = HashMap::new();
    let release = Arc::new(tokio::sync::Notify::new());
    let (started, mut starts) = mpsc::unbounded_channel();
    let handle = |event, permit| {
        let release = release.clone();
        let started = started.clone();
        async move {
            let _permit = permit;
            started.send(event).unwrap();
            if event == 1 {
                release.notified().await;
            }
        }
    };
    spawn_ready_ordered_with(
        &mut queue,
        &mut handlers,
        &mut keys,
        workers.clone(),
        handle,
    );
    // Only the blocked head and an independent lane can occupy the two slots.
    assert_eq!(handlers.len(), 2);
    for expected in [4, 5, 6] {
        let (id, ()) = tokio::time::timeout(Duration::from_secs(2), handlers.join_next_with_id())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let finished_lane = keys.remove(&id).unwrap();
        assert_ne!(finished_lane, lane);
        queue.complete(finished_lane);
        spawn_ready_ordered_with(
            &mut queue,
            &mut handlers,
            &mut keys,
            workers.clone(),
            handle,
        );
        assert!(queue.contains(lane));
        // Consume the starts deterministically, without assuming executor poll order.
        if expected == 4 {
            let mut initial = [starts.recv().await.unwrap(), starts.recv().await.unwrap()];
            initial.sort_unstable();
            assert_eq!(initial, [1, 4]);
        } else {
            assert_eq!(starts.recv().await.unwrap(), expected);
        }
    }
    assert_eq!(workers.available_permits(), 1);
    assert_eq!(queue.pending(), 2);
    assert!(starts.try_recv().is_err()); // Neither follower started while head blocked.
    release.notify_one();
    // Drain accepted lane data using the same scheduling primitive as shutdown.
    while !handlers.is_empty() || queue.pending() > 0 {
        let (id, ()) = tokio::time::timeout(Duration::from_secs(2), handlers.join_next_with_id())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        queue.complete(keys.remove(&id).unwrap());
        spawn_ready_ordered_with(
            &mut queue,
            &mut handlers,
            &mut keys,
            workers.clone(),
            handle,
        );
    }
    assert_eq!(starts.recv().await.unwrap(), 2);
    assert_eq!(starts.recv().await.unwrap(), 3);
    assert!(queue.lanes.is_empty());
    assert!(keys.is_empty());
    assert_eq!(workers.available_permits(), 2);
}

#[test]
fn retiring_ordered_lane_preserves_running_head_and_new_generation() {
    let mut queue = OrderedHandlerQueue::<u8>::default();
    let old = (17, 3, 1);
    let new = (17, 3, 2);
    queue.enqueue(old, 1);
    queue.enqueue(old, 2);
    queue.enqueue(new, 3);
    assert_eq!(queue.start_next(), Some((old, 1)));
    assert!(queue.discard_lane(old));
    assert_eq!(queue.pending(), 1);
    assert!(queue.contains(old));
    assert!(!queue.discard_lane(old));
    queue.complete(old);
    assert!(!queue.contains(old));
    assert_eq!(queue.start_next(), Some((new, 3)));
    queue.complete(new);
    assert!(queue.lanes.is_empty());
}

#[test]
fn retired_ordered_ready_keys_are_compacted_once_per_pass() {
    let mut queue = OrderedHandlerQueue::<u8>::default();
    for generation in 1..=4096 {
        let key = (17, 3, generation);
        queue.enqueue(key, 1);
        assert!(queue.discard_lane(key));
    }
    let live = (18, 3, 4097);
    queue.enqueue(live, 2);
    queue.compact_ready();
    assert_eq!(queue.pending(), 1);
    assert_eq!(queue.ready.len(), 1);
    assert_eq!(queue.start_next(), Some((live, 2)));
}

#[tokio::test]
async fn reliable_ordered_handler_panic_releases_its_lane() {
    for channel in [channels::REGISTRY_CONTROL, channels::AUTH_IDENTITY] {
        let mut dispatcher = OrderedDispatcher::new(1);
        let lane = (17, channel, 1);
        for message in ["panic", "follower"] {
            dispatcher
                .queue(channel)
                .enqueue(lane, ServerEvent::NetworkError(message.into()).into());
        }
        let handle = |envelope: OrderedEvent, permit| async move {
            let _permit = permit;
            if matches!(envelope.event, ServerEvent::NetworkError(message) if message == "panic") {
                panic!("deliberately failing first handler");
            }
        };
        dispatcher.spawn_ready(handle);
        assert_eq!(dispatcher.handlers.len(), 1);
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            dispatcher.handlers.join_next_with_id(),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
        assert!(error.is_panic());
        dispatcher.complete(Err(error));
        dispatcher.spawn_ready(handle);
        let completed = tokio::time::timeout(
            Duration::from_secs(2),
            dispatcher.handlers.join_next_with_id(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(completed.is_ok());
        dispatcher.complete(completed);
        assert!(dispatcher.is_empty());
        assert!(dispatcher.queue(channel).lanes.is_empty());
        assert!(dispatcher.task_keys.is_empty());
        assert_eq!(dispatcher.workers.available_permits(), 1);
        assert_eq!(
            dispatcher.critical_workers.available_permits(),
            CRITICAL_WORKERS
        );
    }
}

#[test]
fn pruning_ordered_followers_preserves_running_head_and_other_lanes() {
    let mut queue = OrderedHandlerQueue::<u8>::default();
    let old_lane = (17, 3, 1);
    let replacement_lane = (17, 3, 2);
    queue.enqueue(old_lane, 1);
    assert_eq!(queue.start_next(), Some((old_lane, 1)));
    queue.enqueue(old_lane, 2);
    queue.enqueue(replacement_lane, 3);
    queue.discard_matching(|event| *event == 2);
    assert_eq!(queue.pending(), 1);
    assert!(queue.contains(old_lane));
    queue.complete(old_lane);
    assert!(!queue.contains(old_lane));
    assert_eq!(queue.start_next(), Some((replacement_lane, 3)));
    queue.complete(replacement_lane);
    assert!(queue.lanes.is_empty());
}

#[tokio::test]
async fn global_ordered_backpressure_keeps_regular_event_admission_open() {
    let mut dispatcher = OrderedDispatcher::new(1);
    for peer in 0..(MAX_PENDING_ORDERED_EVENTS / MAX_PENDING_ORDERED_PER_LANE) {
        for _ in 0..MAX_PENDING_ORDERED_PER_LANE {
            dispatcher.ordered.enqueue(
                (peer as PeerId, 3, 1),
                ServerEvent::NetworkError(String::new()).into(),
            );
        }
    }
    let (control_tx, control) = mpsc::channel(1);
    let (ordered_tx, ordered) = mpsc::channel(1);
    let (_critical_tx, critical) = mpsc::channel(1);
    let mut ingress = IngressChannels::new(control, ordered, critical);
    ordered_tx
        .send(ServerEvent::NetworkError("ordered waiting".into()).into())
        .await
        .unwrap();
    control_tx
        .send(ServerEvent::NetworkError("lifecycle admitted".into()))
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(1), ingress.recv(dispatcher.capacity()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(event.event, ServerEvent::NetworkError(value) if value == "lifecycle admitted")
    );
    assert_eq!(ingress.ordered.len(), 1); // Already admitted ordered data is retained, not dropped.
    dispatcher.ordered.start_next().unwrap();
    let event = tokio::time::timeout(Duration::from_secs(1), ingress.recv(dispatcher.capacity()))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event.event, ServerEvent::NetworkError(value) if value == "ordered waiting"));
}

#[tokio::test]
async fn critical_ordered_ingress_survives_full_ordinary_queues_and_workers() {
    let (control_tx, control) = mpsc::channel(1);
    let (ordered_tx, ordered) = mpsc::channel(1);
    let (critical_tx, critical) = mpsc::channel(1);
    let mut ingress = IngressChannels::new(control, ordered, critical);
    control_tx
        .send(ServerEvent::NetworkError("ordinary control".into()))
        .await
        .unwrap();
    ordered_tx
        .send(ServerEvent::NetworkError("ordinary ordered".into()).into())
        .await
        .unwrap();
    critical_tx
        .send(ServerEvent::NetworkError("identity".into()).into())
        .await
        .unwrap();
    let event = tokio::time::timeout(
        Duration::from_secs(1),
        ingress.recv(IngressAvailability {
            critical: true,
            ..IngressAvailability::default()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(event.event, ServerEvent::NetworkError(value) if value == "identity"));
    assert_eq!(ingress.regular.len(), 1);
    assert_eq!(ingress.ordered.len(), 1);
}

#[tokio::test]
async fn closing_one_ingress_preserves_the_other_buffered_events() {
    let (control_tx, control) = mpsc::channel(1);
    let (ordered_tx, ordered) = mpsc::channel(1);
    let (critical_tx, critical) = mpsc::channel(1);
    let mut ingress = IngressChannels::new(control, ordered, critical);
    drop(critical_tx);
    ordered_tx
        .send(ServerEvent::NetworkError("retained ordered".into()).into())
        .await
        .unwrap();
    drop(control_tx);
    assert!(tokio::time::timeout(
        Duration::from_millis(20),
        ingress.recv(IngressAvailability {
            ordered: false,
            ..IngressAvailability::ALL
        })
    )
    .await
    .is_err());
    assert!(!ingress.open.regular);
    assert_eq!(ingress.ordered.len(), 1);
    let event = tokio::time::timeout(
        Duration::from_secs(1),
        ingress.recv(IngressAvailability::ALL),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(event.event, ServerEvent::NetworkError(value) if value == "retained ordered"));
    drop(ordered_tx);
    assert!(tokio::time::timeout(
        Duration::from_secs(1),
        ingress.recv(IngressAvailability::ALL)
    )
    .await
    .unwrap()
    .is_none());
    assert_eq!(ingress.open, IngressAvailability::default());
}
