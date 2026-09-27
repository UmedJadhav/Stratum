use std::collections::BTreeMap;
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use stratum_consensus::{
    Cluster, Command, DurableState, Entry, Envelope, Error, LogIndex, MAX_KEY_BYTES,
    MAX_LOG_ENTRIES, MAX_OUTBOX_MESSAGES, MAX_SNAPSHOT_BYTES, MemoryStorage, Message, Node, NodeId,
    ProposeResult, QUORUM, RequestId, Role, Storage, Term, TraceEvent, open_file_node,
};

fn id(value: u8) -> NodeId {
    NodeId::new(value).expect("test node ID")
}

fn request(serial: u64) -> RequestId {
    RequestId::new(7, serial).expect("test request ID")
}

fn elect(cluster: &mut Cluster, candidate: NodeId) {
    cluster.start_election(candidate).expect("start election");
    cluster.drain().expect("deliver election");
    assert_eq!(cluster.node(candidate).role(), Role::Leader);
    assert!(cluster.node(candidate).commit_index().0 >= 1);
}

fn put(key: &[u8], value: &[u8]) -> Command {
    Command::Put(key.to_vec(), value.to_vec())
}

#[test]
fn persistence_precedes_messages_and_application_follows_commit() {
    let mut node = Node::open(id(0), MemoryStorage::default(), 32).expect("open node");
    node.start_election().expect("start election");
    let trace = node.take_trace();
    assert!(matches!(
        trace.first(),
        Some(TraceEvent::Persist {
            reason: "start election",
            ..
        })
    ));
    assert_eq!(
        trace
            .iter()
            .filter(|event| matches!(event, TraceEvent::Send { .. }))
            .count(),
        2
    );
    assert_eq!(node.last_applied(), LogIndex(0));
}

#[test]
fn split_vote_then_higher_term_election() {
    let mut cluster = Cluster::new(64, 32).expect("cluster");
    cluster.start_election(id(0)).expect("node 0 election");
    let zero_requests = cluster.take_messages();
    cluster.start_election(id(1)).expect("node 1 election");
    let one_requests = cluster.take_messages();
    // Node 2 grants node 0; crossed requests are rejected because nodes 0 and 1
    // already voted for themselves. Discard every response to preserve the split.
    for message in zero_requests.into_iter().chain(one_requests) {
        cluster.inject(message).expect("inject vote request");
        cluster.deliver_one().expect("deliver vote request");
        cluster.take_messages();
    }
    assert_ne!(cluster.node(id(0)).role(), Role::Leader);
    assert_ne!(cluster.node(id(1)).role(), Role::Leader);
    cluster.take_messages();
    cluster.start_election(id(2)).expect("higher term election");
    cluster.drain().expect("drain higher term");
    assert_eq!(cluster.node(id(2)).role(), Role::Leader);
}

#[test]
fn old_leader_minority_is_fenced_and_replacement_preserves_acknowledged_history() {
    let mut cluster = Cluster::new(128, 32).expect("cluster");
    elect(&mut cluster, id(0));
    cluster
        .propose(id(0), request(1), put(b"safe", b"v1"))
        .expect("propose");
    cluster.drain().expect("commit first value");
    assert_eq!(cluster.node(id(0)).value(b"safe"), Some(b"v1".as_slice()));

    cluster.isolate(id(0));
    cluster.start_election(id(1)).expect("replacement election");
    cluster.drain().expect("elect replacement");
    assert_eq!(cluster.node(id(1)).role(), Role::Leader);
    cluster
        .propose(id(1), request(2), put(b"safe", b"v2"))
        .expect("replacement proposal");
    cluster.drain().expect("replacement commit");

    assert!(
        cluster
            .propose(id(0), request(3), put(b"unsafe", b"minority"))
            .is_ok()
    );
    cluster.take_messages();
    cluster.heal();
    cluster.replicate(id(1)).expect("replacement heartbeat");
    cluster.drain().expect("heal and fence old leader");
    assert_eq!(cluster.node(id(0)).role(), Role::Follower);
    for member in [id(0), id(1), id(2)] {
        assert_eq!(cluster.node(member).value(b"safe"), Some(b"v2".as_slice()));
        assert_eq!(cluster.node(member).value(b"unsafe"), None);
    }
}

#[test]
fn lost_reply_same_id_is_deduplicated_after_leader_change() {
    let mut cluster = Cluster::new(128, 32).expect("cluster");
    elect(&mut cluster, id(0));
    let command = put(b"once", b"only");
    assert!(matches!(
        cluster
            .propose(id(0), request(1), command.clone())
            .expect("propose"),
        ProposeResult::Pending(_)
    ));
    cluster.drain().expect("commit while client reply is lost");
    cluster.isolate(id(0));
    cluster.start_election(id(1)).expect("replacement election");
    cluster.drain().expect("elect replacement");
    assert!(matches!(
        cluster.propose(id(1), request(1), command).expect("retry"),
        ProposeResult::Committed(_)
    ));
    let count = cluster
        .node(id(1))
        .durable_state()
        .log
        .iter()
        .filter(|entry| entry.request == Some(request(1)))
        .count();
    assert_eq!(count, 1);
}

#[test]
fn vote_persistence_survives_restart() {
    let mut cluster = Cluster::new(32, 32).expect("cluster");
    cluster.start_election(id(0)).expect("election messages");
    let request_to_one = cluster
        .take_messages()
        .into_iter()
        .find(|envelope| envelope.to == id(1))
        .expect("vote request to node 1");
    cluster.inject(request_to_one).expect("inject vote request");
    cluster.deliver_one().expect("grant vote");
    cluster.take_messages();
    cluster.crash(id(1)).expect("crash node 1");
    cluster.restart(id(1));
    cluster
        .inject(Envelope {
            from: id(2),
            to: id(1),
            message: Message::RequestVote {
                term: Term(1),
                candidate: id(2),
                last_index: LogIndex(0),
                last_term: Term(0),
            },
        })
        .expect("inject competing request");
    cluster.deliver_one().expect("handle competing request");
    let response = cluster.take_messages().pop().expect("vote response");
    assert!(matches!(
        response.message,
        Message::VoteResponse { granted: false, .. }
    ));
}

#[test]
fn conflicting_suffix_is_replaced_only_after_matching_prefix() {
    let follower_state = DurableState {
        current_term: Term(3),
        voted_for: None,
        snapshot: DurableState::default().snapshot,
        log: vec![
            Entry {
                term: Term(1),
                request: None,
                command: Command::Noop,
            },
            Entry {
                term: Term(2),
                request: Some(request(1)),
                command: put(b"old", b"branch"),
            },
        ],
    };
    let mut follower =
        Node::open(id(2), MemoryStorage::from_state(follower_state), 32).expect("open follower");
    follower
        .handle(
            id(1),
            Message::AppendEntries {
                term: Term(3),
                leader: id(1),
                prev_index: LogIndex(1),
                prev_term: Term(1),
                entries: vec![Entry {
                    term: Term(3),
                    request: Some(request(2)),
                    command: put(b"new", b"branch"),
                }],
                leader_commit: LogIndex(0),
                read_context: None,
            },
        )
        .expect("replace suffix");
    let log = &follower.durable_state().log;
    assert_eq!(log.len(), 2);
    assert_eq!(log[1].term, Term(3));
    assert_eq!(log[1].request, Some(request(2)));
}

#[test]
fn leader_commit_is_capped_by_this_messages_matching_range() {
    let follower_state = DurableState {
        current_term: Term(3),
        voted_for: None,
        snapshot: DurableState::default().snapshot,
        log: vec![
            Entry {
                term: Term(1),
                request: None,
                command: Command::Noop,
            },
            Entry {
                term: Term(2),
                request: Some(request(1)),
                command: put(b"divergent", b"tail"),
            },
        ],
    };
    let mut follower =
        Node::open(id(2), MemoryStorage::from_state(follower_state), 32).expect("open follower");
    follower
        .handle(
            id(1),
            Message::AppendEntries {
                term: Term(3),
                leader: id(1),
                prev_index: LogIndex(1),
                prev_term: Term(1),
                entries: Vec::new(),
                leader_commit: LogIndex(2),
                read_context: None,
            },
        )
        .expect("matching-prefix heartbeat");
    assert_eq!(follower.commit_index(), LogIndex(1));
    assert_eq!(follower.last_applied(), LogIndex(1));
    assert_eq!(follower.value(b"divergent"), None);
    follower
        .handle(
            id(1),
            Message::AppendEntries {
                term: Term(3),
                leader: id(1),
                prev_index: LogIndex(0),
                prev_term: Term(0),
                entries: Vec::new(),
                leader_commit: LogIndex(2),
                read_context: None,
            },
        )
        .expect("delayed shorter heartbeat");
    assert_eq!(follower.commit_index(), LogIndex(1));
    assert_eq!(follower.last_applied(), LogIndex(1));
}

#[test]
fn near_capacity_duplicate_and_replacement_succeed_but_overflow_is_nonmutating() {
    let noop = Entry {
        term: Term(1),
        request: None,
        command: Command::Noop,
    };
    let full_state = DurableState {
        current_term: Term(2),
        voted_for: None,
        snapshot: DurableState::default().snapshot,
        log: vec![noop.clone(); MAX_LOG_ENTRIES],
    };
    let mut duplicate = Node::open(id(2), MemoryStorage::from_state(full_state.clone()), 32)
        .expect("open full follower");
    duplicate
        .handle(
            id(1),
            Message::AppendEntries {
                term: Term(2),
                leader: id(1),
                prev_index: LogIndex((MAX_LOG_ENTRIES - 1) as u64),
                prev_term: Term(1),
                entries: vec![noop.clone()],
                leader_commit: LogIndex(0),
                read_context: None,
            },
        )
        .expect("duplicate at capacity");
    assert_eq!(duplicate.durable_state().log.len(), MAX_LOG_ENTRIES);

    let replacement = Entry {
        term: Term(2),
        request: None,
        command: Command::Noop,
    };
    let mut replaced = Node::open(id(2), MemoryStorage::from_state(full_state), 32)
        .expect("open replacement follower");
    replaced
        .handle(
            id(1),
            Message::AppendEntries {
                term: Term(2),
                leader: id(1),
                prev_index: LogIndex((MAX_LOG_ENTRIES - 2) as u64),
                prev_term: Term(1),
                entries: vec![replacement.clone(), replacement.clone()],
                leader_commit: LogIndex(0),
                read_context: None,
            },
        )
        .expect("replacement at capacity");
    assert_eq!(replaced.durable_state().log.len(), MAX_LOG_ENTRIES);
    assert_eq!(
        replaced.durable_state().log[MAX_LOG_ENTRIES - 1].term,
        Term(2)
    );

    let almost_full = DurableState {
        current_term: Term(2),
        voted_for: None,
        snapshot: DurableState::default().snapshot,
        log: vec![noop; MAX_LOG_ENTRIES - 1],
    };
    let mut overflow = Node::open(id(2), MemoryStorage::from_state(almost_full), 32)
        .expect("open almost-full follower");
    let before = overflow.durable_state().clone();
    assert!(matches!(
        overflow.handle(
            id(1),
            Message::AppendEntries {
                term: Term(2),
                leader: id(1),
                prev_index: LogIndex((MAX_LOG_ENTRIES - 1) as u64),
                prev_term: Term(1),
                entries: vec![replacement.clone(), replacement],
                leader_commit: LogIndex(0),
                read_context: None,
            },
        ),
        Err(Error::LimitExceeded("retained log entries"))
    ));
    assert_eq!(overflow.durable_state(), &before);
}

#[test]
fn previous_term_entry_is_not_committed_by_replica_count_alone() {
    let state = DurableState {
        current_term: Term(1),
        voted_for: None,
        snapshot: DurableState::default().snapshot,
        log: vec![Entry {
            term: Term(1),
            request: Some(request(1)),
            command: put(b"old", b"term"),
        }],
    };
    let mut node = Node::open(id(0), MemoryStorage::from_state(state), 32).expect("open node");
    node.start_election().expect("term 2 election");
    node.handle(
        id(1),
        Message::VoteResponse {
            term: Term(2),
            granted: true,
        },
    )
    .expect("win election");
    assert_eq!(node.role(), Role::Leader);
    // A follower reports only the term-1 position. That is a quorum for index 1,
    // but Figure 8's rule forbids directly committing it in term 2.
    node.handle(
        id(1),
        Message::AppendResponse {
            term: Term(2),
            success: true,
            match_index: LogIndex(1),
            conflict_index: LogIndex(2),
            read_context: None,
        },
    )
    .expect("old entry response");
    assert_eq!(node.commit_index(), LogIndex(0));
    assert_eq!(node.value(b"old"), None);
}

#[test]
fn explicit_read_barrier_rejects_before_quorum_and_stale_leader() {
    let mut cluster = Cluster::new(128, 32).expect("cluster");
    elect(&mut cluster, id(0));
    cluster
        .propose(id(0), request(1), put(b"read", b"safe"))
        .expect("proposal");
    cluster.drain().expect("commit");
    let token = cluster.begin_read(id(0)).expect("begin barrier");
    assert!(cluster.node_mut(id(0)).read(&token, b"read").is_err());
    cluster.drain().expect("complete barrier round");
    assert_eq!(
        cluster
            .node_mut(id(0))
            .read(&token, b"read")
            .expect("safe read"),
        Some(b"safe".to_vec())
    );
    assert!(cluster.node_mut(id(0)).read(&token, b"read").is_err());
    cluster.isolate(id(0));
    cluster.start_election(id(1)).expect("new election");
    cluster.drain().expect("elect new leader");
    cluster.heal();
    cluster.replicate(id(1)).expect("fence old leader");
    cluster.drain().expect("deliver fence");
    assert!(cluster.node_mut(id(0)).read(&token, b"read").is_err());
}

#[test]
fn interrupted_snapshot_restarts_at_zero_then_catches_up_slow_follower() {
    let mut cluster = Cluster::new(256, 8).expect("cluster");
    elect(&mut cluster, id(0));
    cluster.isolate(id(2));
    for serial in 1..=4 {
        cluster
            .propose(
                id(0),
                request(serial),
                put(format!("k{serial}").as_bytes(), &[serial as u8; 12]),
            )
            .expect("proposal");
        cluster.drain().expect("commit through majority");
    }
    let snapshot = cluster.node_mut(id(0)).compact().expect("compact leader");
    assert!(snapshot.last_index.0 >= 5);
    cluster.heal();
    cluster.replicate(id(0)).expect("start catch-up");
    let first_chunk = cluster
        .take_messages()
        .into_iter()
        .find(|message| {
            message.to == id(2) && matches!(message.message, Message::InstallSnapshot { .. })
        })
        .expect("first snapshot chunk");
    cluster
        .inject(first_chunk.clone())
        .expect("deliver first chunk");
    cluster.deliver_one().expect("stage first chunk");
    cluster.take_messages(); // simulate lost progress response and leader retry from zero
    cluster.inject(first_chunk).expect("retry first chunk");
    cluster.deliver_one().expect("restage first chunk");
    cluster.drain().expect("finish chunk exchange");
    cluster.replicate(id(0)).expect("post snapshot append");
    cluster.drain().expect("catch up suffix and commit");
    assert_eq!(
        cluster.node(id(2)).durable_state().snapshot.identity,
        snapshot.identity
    );
    assert_eq!(cluster.node(id(2)).value(b"k4"), Some([4u8; 12].as_slice()));
    assert!(cluster.queued() <= 256);
}

#[test]
fn delayed_snapshot_cannot_roll_back_already_applied_state() {
    let mut cluster = Cluster::new(256, 4096).expect("cluster");
    elect(&mut cluster, id(0));
    cluster.isolate(id(2));
    cluster
        .propose(id(0), request(1), put(b"version", b"old"))
        .expect("old proposal");
    cluster.drain().expect("commit old value");
    cluster.node_mut(id(0)).compact().expect("old snapshot");
    cluster.replicate(id(0)).expect("snapshot send");
    let delayed = cluster
        .take_messages()
        .into_iter()
        .find(|envelope| {
            envelope.to == id(2) && matches!(envelope.message, Message::InstallSnapshot { .. })
        })
        .expect("captured old snapshot");

    cluster.heal();
    cluster
        .propose(id(0), request(2), put(b"version", b"new"))
        .expect("new proposal");
    cluster.drain().expect("snapshot and suffix catch-up");
    cluster.replicate(id(0)).expect("commit propagation");
    cluster.drain().expect("apply new value everywhere");
    assert_eq!(
        cluster.node(id(2)).value(b"version"),
        Some(b"new".as_slice())
    );
    let applied = cluster.node(id(2)).last_applied();
    cluster.inject(delayed).expect("inject delayed snapshot");
    cluster.drain().expect("ignore delayed snapshot");
    assert_eq!(cluster.node(id(2)).last_applied(), applied);
    assert_eq!(
        cluster.node(id(2)).value(b"version"),
        Some(b"new".as_slice())
    );
}

#[derive(Debug, Default)]
struct FailingStorage;

impl Storage for FailingStorage {
    fn load(&mut self) -> Result<Option<DurableState>, Error> {
        Ok(None)
    }

    fn save(&mut self, _state: &DurableState) -> Result<(), Error> {
        Err(std::io::Error::other("injected sync failure").into())
    }
}

#[test]
fn uncertain_persistence_failure_poisons_node_authority() {
    let mut node = Node::open(id(0), FailingStorage, 32).expect("open failing node");
    assert!(matches!(node.start_election(), Err(Error::Io(_))));
    assert!(matches!(node.start_election(), Err(Error::Poisoned)));
    assert!(node.take_outbox().is_empty());
}

#[test]
fn logical_limits_reject_before_mutation_and_bound_diagnostics() {
    let mut cluster = Cluster::new(32, 32).expect("cluster");
    elect(&mut cluster, id(0));
    let before = cluster.node(id(0)).durable_state().log.len();
    assert!(matches!(
        cluster.propose(
            id(0),
            request(1),
            Command::Delete(vec![0; MAX_KEY_BYTES + 1])
        ),
        Err(Error::LimitExceeded("command key bytes"))
    ));
    assert_eq!(cluster.node(id(0)).durable_state().log.len(), before);
    assert!(Node::open(id(0), MemoryStorage::default(), MAX_SNAPSHOT_BYTES + 1).is_err());

    let oversized_state = DurableState {
        current_term: Term(1),
        voted_for: None,
        snapshot: DurableState::default().snapshot,
        log: vec![
            Entry {
                term: Term(1),
                request: None,
                command: Command::Noop,
            };
            MAX_LOG_ENTRIES + 1
        ],
    };
    assert!(Node::open(id(0), MemoryStorage::from_state(oversized_state), 32).is_err());

    let mut standalone = Node::open(id(0), MemoryStorage::default(), 32).expect("standalone");
    while standalone.start_election().is_ok() {}
    assert_eq!(standalone.take_outbox().len(), MAX_OUTBOX_MESSAGES);
    for _ in 0..500 {
        standalone
            .start_election()
            .expect("bounded diagnostic election");
        standalone.take_outbox();
    }
    assert!(standalone.dropped_trace_events() > 0);
}

#[test]
fn file_storage_recovers_term_vote_and_log_without_applying_uncommitted_tail() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let root = std::env::temp_dir().join(format!("stratum-consensus-{unique}"));
    {
        let mut node = open_file_node(id(0), &root, 32).expect("open file node");
        assert!(open_file_node(id(0), &root, 32).is_err());
        node.start_election().expect("persist election");
    }
    let node = open_file_node(id(0), &root, 32).expect("reopen file node");
    assert_eq!(node.term(), Term(1));
    assert_eq!(node.durable_state().voted_for, Some(id(0)));
    assert_eq!(node.last_applied(), LogIndex(0));
    drop(node);
    assert!(open_file_node(id(1), &root, 32).is_err());
    fs::remove_dir_all(&root).expect("remove private test root");
}

#[test]
fn file_storage_refuses_adoption_unknown_entries_and_managed_symlinks() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let base = std::env::temp_dir().join(format!("stratum-consensus-root-contract-{unique}"));
    fs::create_dir(&base).expect("create private base");

    let empty = base.join("empty-existing");
    fs::create_dir(&empty).expect("create empty root");
    assert!(open_file_node(id(0), &empty, 32).is_err());

    let managed = base.join("managed");
    {
        let _node = open_file_node(id(0), &managed, 32).expect("create managed root");
    }
    fs::write(managed.join("SURPRISE"), b"foreign").expect("add unknown entry");
    assert!(open_file_node(id(0), &managed, 32).is_err());
    fs::remove_file(managed.join("SURPRISE")).expect("remove unknown entry");

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let foreign = base.join("foreign");
        fs::write(&foreign, b"must stay unchanged").expect("write foreign file");
        fs::remove_file(managed.join("raft-state.bin")).expect("remove managed state");
        symlink(&foreign, managed.join("raft-state.bin")).expect("install state symlink");
        assert!(open_file_node(id(0), &managed, 32).is_err());
        assert_eq!(
            fs::read(&foreign).expect("read foreign file"),
            b"must stay unchanged"
        );
    }

    fs::remove_dir_all(&base).expect("remove private base");
}

#[test]
fn file_storage_discards_bounded_regular_unpublished_pending_image() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let root = std::env::temp_dir().join(format!("stratum-consensus-pending-{unique}"));
    {
        let mut node = open_file_node(id(0), &root, 32).expect("create managed root");
        node.start_election().expect("publish term one");
    }
    fs::write(
        root.join("raft-state.pending"),
        b"interrupted-uncommitted-image",
    )
    .expect("write interrupted pending image");
    let node = open_file_node(id(0), &root, 32).expect("recover canonical state");
    assert_eq!(node.term(), Term(1));
    assert!(!root.join("raft-state.pending").exists());
    drop(node);
    fs::remove_dir_all(&root).expect("remove private root");
}

#[test]
fn independent_ack_oracle_matches_every_applied_state() {
    let mut cluster = Cluster::new(256, 32).expect("cluster");
    elect(&mut cluster, id(0));
    let mut oracle = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    for serial in 1..=10 {
        let key = format!("key-{}", serial % 3).into_bytes();
        let value = format!("value-{serial}").into_bytes();
        cluster
            .propose(
                id(0),
                request(serial),
                Command::Put(key.clone(), value.clone()),
            )
            .expect("proposal");
        cluster.drain().expect("commit");
        oracle.insert(key, value);
    }
    assert_eq!(QUORUM, 2);
    for member in [id(0), id(1), id(2)] {
        for (key, value) in &oracle {
            assert_eq!(cluster.node(member).value(key), Some(value.as_slice()));
        }
        assert_eq!(
            cluster.node(member).last_applied(),
            cluster.node(member).commit_index()
        );
    }
}
