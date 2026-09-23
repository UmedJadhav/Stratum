use std::thread;
use stratum_shard::{deferred::Deferred, routing::*};
const LIMIT: usize = stratum_format::MAX_RECORD_BYTES;
fn setup() -> (Router, Vec<Owner>, Deferred) {
    let (r, o) = Router::new(Config {
        shards: 1,
        ingresses: 1,
        inbox: 2,
        credits: 2,
        connections: 2,
    })
    .unwrap();
    let d = Deferred::new(r.clone(), 0, 2, LIMIT).unwrap();
    (r, o, d)
}
fn get() -> Operation {
    Operation::Get(b"key".as_slice().into())
}
#[test]
fn output_reservation_outlives_router_credit_and_short_send() {
    let (r, o, mut d) = setup();
    let c = d.connect().unwrap();
    d.submit(c, 7, get()).unwrap();
    r.stop();
    o.into_iter().next().unwrap().run(|_| Outcome::Value(None));
    assert_eq!(d.collect().unwrap(), 1);
    assert_eq!(r.usage().outstanding, 0);
    assert_eq!(d.usage().reserved_bytes, LIMIT);
    assert_eq!(d.submit(c, 8, get()).unwrap_err().reason, Rejection::Busy);
    d.set_output(c, b"response".as_slice().into()).unwrap();
    d.send_started(c, 8).unwrap();
    d.send_completed(c, Some(3)).unwrap();
    assert_eq!(d.output(c).unwrap().unwrap(), b"ponse");
    assert_eq!(d.usage().reserved_bytes, LIMIT);
    d.send_started(c, 5).unwrap();
    d.send_completed(c, Some(5)).unwrap();
    assert_eq!(d.usage().reserved_bytes, 0);
    assert!(d.is_idle(c).unwrap());
}
#[test]
fn closing_generation_waits_for_backend_and_both_terminal_kernel_owners() {
    let (r, o, mut d) = setup();
    let c = d.connect().unwrap();
    d.receive_started(c).unwrap();
    d.submit(c, 2, get()).unwrap();
    d.close(c).unwrap();
    assert_eq!(d.usage().closing, 1);
    assert_eq!(d.usage().reserved_bytes, LIMIT);
    assert_eq!(r.usage().outstanding, 1);
    r.stop();
    o.into_iter().next().unwrap().run(|_| Outcome::Written(1));
    d.collect().unwrap();
    assert_eq!(d.usage().reserved_bytes, 0);
    assert_eq!(d.usage().connections_including_closing, 1);
    // Only the terminal CQE releases receive ownership; MORE must not call this.
    d.receive_terminal(c).unwrap();
    assert_eq!(d.usage().connections_including_closing, 0);
    let next = d.connect().unwrap();
    assert_eq!(next.slot, c.slot);
    assert_ne!(next.generation, c.generation);
    assert!(d.receive_terminal(c).is_err());
}
#[test]
fn closing_transmit_retains_response_and_slot_until_terminal() {
    let (r, o, mut d) = setup();
    let c = d.connect().unwrap();
    d.submit(c, 1, get()).unwrap();
    r.stop();
    o.into_iter().next().unwrap().run(|_| Outcome::Written(1));
    d.collect().unwrap();
    d.set_output(c, b"ok".as_slice().into()).unwrap();
    d.send_started(c, 2).unwrap();
    d.close(c).unwrap();
    assert_eq!(d.usage().reserved_bytes, LIMIT);
    assert_eq!(d.usage().kernel_operations, 1);
    d.send_completed(c, None).unwrap();
    assert_eq!(d.usage().reserved_bytes, 0);
    assert_eq!(d.usage().connections_including_closing, 0);
}
#[test]
fn rejected_admission_rolls_back_and_no_uncharged_backlog() {
    let (r, _o, mut d) = setup();
    let a = d.connect().unwrap();
    let b = d.connect().unwrap();
    d.submit(a, 1, get()).unwrap();
    d.submit(b, 1, get()).unwrap();
    assert!(d.connect().is_err());
    assert_eq!(d.usage().reserved_bytes, 2 * LIMIT);
    r.stop();
    let error = d.submit(a, 2, get()).unwrap_err();
    assert_eq!(error.reason, Rejection::Busy);
    assert_eq!(d.usage().reserved_bytes, 2 * LIMIT);
    let (r, _o, mut d) = setup();
    let c = d.connect().unwrap();
    r.stop();
    assert_eq!(
        d.submit(c, 1, get()).unwrap_err().reason,
        Rejection::Stopped
    );
    assert_eq!(d.usage().reserved_bytes, 0);
}
#[test]
fn malformed_send_cqe_cannot_release_owner() {
    let (r, o, mut d) = setup();
    let c = d.connect().unwrap();
    d.submit(c, 1, get()).unwrap();
    r.stop();
    let worker = thread::spawn(move || o.into_iter().next().unwrap().run(|_| Outcome::Written(1)));
    worker.join().unwrap();
    d.collect().unwrap();
    d.set_output(c, b"ok".as_slice().into()).unwrap();
    d.send_started(c, 2).unwrap();
    assert!(d.send_completed(c, Some(3)).is_err());
    assert_eq!(d.usage().kernel_operations, 1);
    assert_eq!(d.usage().reserved_bytes, LIMIT);
}

#[test]
fn full_queue_returns_exact_command_and_preserves_existing_reservations() {
    let (r, _o) = Router::new(Config {
        shards: 1,
        ingresses: 1,
        inbox: 1,
        credits: 3,
        connections: 3,
    })
    .unwrap();
    let mut d = Deferred::new(r.clone(), 0, 3, LIMIT).unwrap();
    let a = d.connect().unwrap();
    let b = d.connect().unwrap();
    d.submit(a, 1, get()).unwrap();
    let before = d.usage().reserved_bytes;
    let original = Operation::Put(
        b"exact-key".as_slice().into(),
        b"exact-value".as_slice().into(),
    );
    let error = d.submit(b, 2, original).unwrap_err();
    assert_eq!(error.reason, Rejection::Full);
    assert_eq!(
        error.operation,
        Operation::Put(
            b"exact-key".as_slice().into(),
            b"exact-value".as_slice().into()
        )
    );
    assert_eq!(d.usage().reserved_bytes, before);
    assert_eq!(r.usage().outstanding, 1);
    assert!(d.is_idle(b).unwrap());
}
#[test]
fn constructor_metadata_rejects_without_connection_side_effect() {
    let (r, _o, _d) = setup();
    assert!(Deferred::new(r.clone(), 1, 2, LIMIT).is_err());
    assert!(Deferred::new(r.clone(), 0, 1, LIMIT).is_err());
    assert!(r.connect(0).is_ok());
    assert!(r.connect(0).is_ok());
}

#[test]
fn application_status_preserved_and_oversized_reply_never_queued() {
    let (r, o, mut d) = setup();
    let c = d.connect().unwrap();
    d.submit(c, 8, get()).unwrap();
    r.stop();
    o.into_iter().next().unwrap().run(|_| Outcome::Application {
        status: stratum_protocol::Status::Indeterminate,
        value: Box::default(),
    });
    d.collect().unwrap();
    assert!(
        matches!(&d.ready(c).unwrap().unwrap().outcome,Outcome::Application {status:stratum_protocol::Status::Indeterminate,value} if value.is_empty())
    );
    let (r, o, mut d) = setup();
    let c = d.connect().unwrap();
    d.submit(c, 9, get()).unwrap();
    r.stop();
    assert!(
        !o.into_iter().next().unwrap().run(|_| Outcome::Application {
            status: stratum_protocol::Status::Success,
            value: vec![1; stratum_format::MAX_VALUE_BYTES + 1].into()
        })
    );
    d.collect().unwrap();
    assert!(matches!(
        d.ready(c).unwrap().unwrap().outcome,
        Outcome::OwnerFailed
    ));
    assert_eq!(d.usage().reserved_bytes, LIMIT);
}
