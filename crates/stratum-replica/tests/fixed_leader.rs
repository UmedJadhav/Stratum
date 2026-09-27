use std::fs;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU16, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use stratum_replica::{
    AckPolicy, ClientId, Cluster, Config, Envelope, Error, Operation, ReplicaId, RequestId,
    Sequence, SimulatedTransport, SubmitResult, Transport,
};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn create(name: &str) -> Self {
        let ordinal = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scratch/replica-tests")
            .join(format!("{name}-{}-{ordinal}", std::process::id()));
        fs::create_dir_all(root.parent().expect("test path has parent"))
            .expect("create private test parent");
        assert!(!root.exists(), "unique test root must not already exist");
        Self(root)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        if self.0.exists() {
            fs::remove_dir_all(&self.0).expect("remove test-owned directory");
        }
    }
}

fn config(policy: AckPolicy, backlog: usize, dedup: usize) -> Config {
    Config {
        followers: NonZeroU16::new(1).expect("one is non-zero"),
        backlog_records: NonZeroUsize::new(backlog).expect("test backlog is non-zero"),
        dedup_records_per_client: NonZeroUsize::new(dedup).expect("test window is non-zero"),
        ack_policy: policy,
    }
}

fn request(serial: u64) -> RequestId {
    RequestId::new(ClientId(7), serial).expect("positive request serial")
}

fn put(value: &[u8]) -> Operation {
    Operation::Put {
        key: b"key".to_vec(),
        value: value.to_vec(),
    }
}

fn drain<T: stratum_replica::Transport>(cluster: &mut Cluster<T>) {
    while cluster.step().expect("scheduled delivery succeeds") {}
}

#[test]
fn duplicate_request_returns_original_sequence_and_conflict_is_rejected() {
    let directory = TestDirectory::create("duplicate");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");

    let first = cluster.submit(request(1), put(b"a")).expect("first submit");
    let duplicate = cluster
        .submit(request(1), put(b"a"))
        .expect("duplicate submit");

    assert_eq!(first, duplicate);
    assert_eq!(cluster.durable_len(ReplicaId(0)).expect("leader exists"), 1);
    assert!(matches!(
        cluster.submit(request(1), put(b"different")),
        Err(Error::ConflictingRequestId { .. })
    ));
}

#[test]
fn lost_client_reply_is_recovered_by_idempotent_retry() {
    let directory = TestDirectory::create("lost-reply");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");

    let ignored_reply = cluster
        .submit(request(1), put(b"durable"))
        .expect("leader durable");
    let retry_reply = cluster
        .submit(request(1), put(b"durable"))
        .expect("safe retry");

    assert_eq!(ignored_reply, retry_reply);
    assert_eq!(cluster.read_leader(b"key").value, Some(b"durable".to_vec()));
    assert_eq!(cluster.durable_len(ReplicaId(0)).expect("leader exists"), 1);
}

#[test]
fn reordered_record_is_rejected_then_retransmission_catches_follower_up() {
    let directory = TestDirectory::create("reorder");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(32).expect("non-zero")),
    )
    .expect("open cluster");
    cluster.submit(request(1), put(b"one")).expect("submit one");
    cluster.submit(request(2), put(b"two")).expect("submit two");
    assert!(cluster.transport_mut().move_to_front(1));

    assert!(matches!(cluster.step(), Err(Error::SequenceGap { .. })));
    assert_eq!(
        cluster.durable_len(ReplicaId(1)).expect("follower exists"),
        0
    );
    cluster.retransmit_outstanding().expect("retransmit");
    drain(&mut cluster);

    assert_eq!(
        cluster.durable_len(ReplicaId(1)).expect("follower exists"),
        2
    );
    assert_eq!(
        cluster.backlog_len(ReplicaId(1)).expect("follower exists"),
        0
    );
}

#[test]
fn duplicate_replication_record_is_idempotent() {
    let directory = TestDirectory::create("duplicate-record");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");
    cluster.submit(request(1), put(b"one")).expect("submit");
    assert!(
        cluster
            .transport_mut()
            .duplicate_at(0)
            .expect("duplicate fits")
    );
    drain(&mut cluster);

    assert_eq!(
        cluster.durable_len(ReplicaId(1)).expect("follower exists"),
        1
    );
    assert_eq!(
        cluster.backlog_len(ReplicaId(1)).expect("follower exists"),
        0
    );
}

#[test]
fn slow_follower_saturates_bounded_backlog_before_third_mutation() {
    let directory = TestDirectory::create("backlog");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 2, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");
    cluster.submit(request(1), put(b"one")).expect("submit one");
    cluster.submit(request(2), put(b"two")).expect("submit two");

    assert!(matches!(
        cluster.submit(request(3), put(b"three")),
        Err(Error::BacklogFull { capacity: 2, .. })
    ));
    assert_eq!(cluster.durable_len(ReplicaId(0)).expect("leader exists"), 2);
    assert_eq!(cluster.read_leader(b"key").value, Some(b"two".to_vec()));
}

#[test]
fn restart_preserves_dedup_and_expired_ids_fail_closed() {
    let directory = TestDirectory::create("restart-dedup");
    {
        let mut cluster = Cluster::open(
            &directory.0,
            config(AckPolicy::LeaderDurable, 4, 2),
            SimulatedTransport::new(NonZeroUsize::new(32).expect("non-zero")),
        )
        .expect("open cluster");
        for serial in 1..=3 {
            cluster
                .submit(
                    request(serial),
                    put(&[u8::try_from(serial).expect("small")]),
                )
                .expect("submit");
            drain(&mut cluster);
        }
    }

    let mut reopened = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 2),
        SimulatedTransport::new(NonZeroUsize::new(32).expect("non-zero")),
    )
    .expect("reopen cluster");
    assert!(matches!(
        reopened.submit(request(1), put(&[1])),
        Err(Error::DedupHistoryExpired {
            highest_seen: 3,
            ..
        })
    ));
    let retry = reopened
        .submit(request(3), put(&[3]))
        .expect("retained retry");
    assert!(matches!(retry, SubmitResult::Acknowledged(ack) if ack.sequence.0 == 3));
    assert_eq!(
        reopened.durable_len(ReplicaId(0)).expect("leader exists"),
        3
    );
}

#[test]
fn all_replica_policy_waits_for_follower_durability() {
    let directory = TestDirectory::create("all-durable");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::AllReplicasDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");
    let operation = put(b"all");

    assert!(matches!(
        cluster
            .submit(request(1), operation.clone())
            .expect("submit"),
        SubmitResult::PendingReplication { .. }
    ));
    assert!(cluster.step().expect("deliver append"));
    assert!(matches!(
        cluster.poll(request(1), &operation).expect("poll"),
        Some(SubmitResult::PendingReplication { .. })
    ));
    assert!(cluster.step().expect("deliver persisted"));
    assert!(
        matches!(cluster.poll(request(1), &operation).expect("poll"), Some(SubmitResult::Acknowledged(ack)) if ack.policy == AckPolicy::AllReplicasDurable)
    );
}

#[test]
fn follower_restart_behind_accepts_authoritative_retransmission() {
    let directory = TestDirectory::create("follower-restart");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");
    cluster.submit(request(1), put(b"one")).expect("submit");
    cluster
        .transport_mut()
        .drop_at(0)
        .expect("append is queued");

    cluster
        .restart_follower(ReplicaId(1))
        .expect("restart behind follower");
    cluster.retransmit_outstanding().expect("retransmit");
    drain(&mut cluster);

    assert_eq!(
        cluster.durable_len(ReplicaId(1)).expect("follower exists"),
        1
    );
}

#[test]
fn follower_reads_and_failover_are_explicitly_refused() {
    let directory = TestDirectory::create("no-failover");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    )
    .expect("open cluster");

    assert!(matches!(
        cluster.read_follower(ReplicaId(1), b"key"),
        Err(Error::FollowerReadsUnsupported)
    ));
    assert!(matches!(
        cluster.promote(ReplicaId(1)),
        Err(Error::FailoverUnsupported)
    ));
}

#[test]
fn leader_restart_before_all_replica_ack_recovers_pending_work() {
    let directory = TestDirectory::create("leader-before-ack");
    let operation = put(b"pending");
    {
        let mut cluster = Cluster::open(
            &directory.0,
            config(AckPolicy::AllReplicasDurable, 4, 4),
            SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
        )
        .expect("open cluster");
        assert!(matches!(
            cluster
                .submit(request(1), operation.clone())
                .expect("leader persists"),
            SubmitResult::PendingReplication { .. }
        ));
    }

    let mut reopened = Cluster::open(
        &directory.0,
        config(AckPolicy::AllReplicasDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("restart leader");
    assert!(matches!(
        reopened.poll(request(1), &operation).expect("poll"),
        Some(SubmitResult::PendingReplication { .. })
    ));
    reopened.retransmit_outstanding().expect("retransmit");
    drain(&mut reopened);
    assert!(matches!(
        reopened.poll(request(1), &operation).expect("poll"),
        Some(SubmitResult::Acknowledged(_))
    ));
}

#[test]
fn leader_restart_after_ack_returns_same_durable_outcome() {
    let directory = TestDirectory::create("leader-after-ack");
    let operation = put(b"acknowledged");
    let original = {
        let mut cluster = Cluster::open(
            &directory.0,
            config(AckPolicy::AllReplicasDurable, 4, 4),
            SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
        )
        .expect("open cluster");
        cluster
            .submit(request(1), operation.clone())
            .expect("submit");
        drain(&mut cluster);
        cluster
            .poll(request(1), &operation)
            .expect("poll")
            .expect("known request")
    };

    let mut reopened = Cluster::open(
        &directory.0,
        config(AckPolicy::AllReplicasDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("restart leader");
    let retry = reopened
        .submit(request(1), operation)
        .expect("retry after restart");
    assert_eq!(retry, original);
    assert_eq!(
        reopened.durable_len(ReplicaId(0)).expect("leader exists"),
        1
    );
}

#[test]
fn incomplete_atomic_record_suffix_is_discarded_on_restart() {
    let directory = TestDirectory::create("partial-record");
    {
        let mut cluster = Cluster::open(
            &directory.0,
            config(AckPolicy::LeaderDurable, 4, 4),
            SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
        )
        .expect("open cluster");
        cluster
            .submit(request(1), put(b"complete"))
            .expect("submit");
    }
    let path = directory.0.join("replica-0/ordered.log");
    let complete_len = fs::metadata(&path).expect("journal metadata").len();
    let mut file = OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open journal");
    file.write_all(b"STRRE").expect("append torn prefix");
    file.sync_all().expect("sync torn prefix");
    drop(file);

    let reopened = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("truncate incomplete suffix");
    assert_eq!(
        reopened.read_leader(b"key").value,
        Some(b"complete".to_vec())
    );
    assert_eq!(
        fs::metadata(path).expect("journal metadata").len(),
        complete_len
    );
}

#[test]
fn second_live_owner_is_refused() {
    let directory = TestDirectory::create("exclusive-owner");
    let first = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    )
    .expect("first owner");

    let second = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    );
    assert!(matches!(second, Err(Error::Locked)));
    drop(first);
}

#[test]
fn unidentified_existing_directory_is_never_adopted() {
    let directory = TestDirectory::create("unknown-root");
    fs::create_dir(&directory.0).expect("create foreign directory");
    fs::write(directory.0.join("foreign"), b"not a database").expect("write foreign file");

    let opened = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    );
    assert!(opened.is_err());
    assert_eq!(
        fs::read(directory.0.join("foreign")).expect("foreign file remains"),
        b"not a database"
    );
}

#[test]
fn incompatible_durable_identity_is_refused() {
    let directory = TestDirectory::create("identity");
    {
        Cluster::open(
            &directory.0,
            config(AckPolicy::LeaderDurable, 4, 4),
            SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
        )
        .expect("initialize");
    }

    let incompatible = Cluster::open(
        &directory.0,
        config(AckPolicy::AllReplicasDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    );
    assert!(matches!(incompatible, Err(Error::InvalidRoot(_))));
}

#[test]
fn corrupted_length_header_is_not_mistaken_for_torn_tail() {
    let directory = TestDirectory::create("header-checksum");
    {
        let mut cluster = Cluster::open(
            &directory.0,
            config(AckPolicy::LeaderDurable, 4, 4),
            SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
        )
        .expect("initialize");
        cluster.submit(request(1), put(b"value")).expect("submit");
    }
    let path = directory.0.join("replica-0/ordered.log");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open log");
    let mut original = [0_u8; 4];
    file.seek(SeekFrom::Start(8)).expect("seek length");
    file.read_exact(&mut original).expect("read length");
    original[0] ^= 1;
    file.seek(SeekFrom::Start(8)).expect("seek length");
    file.write_all(&original).expect("corrupt protected length");
    file.sync_all().expect("sync corruption");
    drop(file);

    let reopened = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    );
    assert!(matches!(
        reopened,
        Err(Error::CorruptJournal("header checksum mismatch"))
    ));
}

#[test]
fn oversized_journal_is_refused_before_recovery_allocation() {
    let directory = TestDirectory::create("journal-bound");
    {
        Cluster::open(
            &directory.0,
            config(AckPolicy::LeaderDurable, 4, 4),
            SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
        )
        .expect("initialize");
    }
    let path = directory.0.join("replica-0/ordered.log");
    OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open log")
        .set_len(16 * 1_048_576 + 1)
        .expect("extend sparse test log");

    let reopened = Cluster::open(
        &directory.0,
        config(AckPolicy::LeaderDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(8).expect("non-zero")),
    );
    assert!(matches!(
        reopened,
        Err(Error::InvalidRoot("journal exceeds byte limit"))
    ));
}

#[test]
fn retired_ack_is_ignored_and_future_ack_is_rejected_without_buffer_growth() {
    let directory = TestDirectory::create("ack-bound");
    let mut cluster = Cluster::open(
        &directory.0,
        config(AckPolicy::AllReplicasDurable, 4, 4),
        SimulatedTransport::new(NonZeroUsize::new(16).expect("non-zero")),
    )
    .expect("open cluster");
    cluster.submit(request(1), put(b"one")).expect("submit");
    drain(&mut cluster);
    assert_eq!(cluster.buffered_ack_len(ReplicaId(1)).expect("follower"), 0);

    cluster
        .transport_mut()
        .send(Envelope::Persisted {
            from: ReplicaId(1),
            to: ReplicaId(0),
            sequence: Sequence(1),
        })
        .expect("queue retired duplicate");
    assert!(cluster.step().expect("retired duplicate is idempotent"));
    assert_eq!(cluster.buffered_ack_len(ReplicaId(1)).expect("follower"), 0);

    cluster
        .transport_mut()
        .send(Envelope::Persisted {
            from: ReplicaId(1),
            to: ReplicaId(0),
            sequence: Sequence(99),
        })
        .expect("queue future ack");
    assert!(matches!(cluster.step(), Err(Error::CorruptJournal(_))));
    assert_eq!(cluster.buffered_ack_len(ReplicaId(1)).expect("follower"), 0);
}
