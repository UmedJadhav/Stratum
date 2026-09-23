//! Background-storage adapter. No maintenance runs after a successful mutation's durable ACK.
use super::*;
/// Actual buffered durable storage with bounded background maintenance.
/// Backend serialization retains its sole sequence authority. No auto retries.
pub struct DurableBackend(pub stratum_background::Background);
impl DurableBackend {
    pub fn open(
        path: impl AsRef<std::path::Path>,
        options: stratum_background::Options,
    ) -> Result<Self, stratum_background::Error> {
        Ok(Self(stratum_background::Background::open(path, options)?))
    }
}
impl Backend for DurableBackend {
    fn execute(&mut self, r: Frame<'_>) -> Reply {
        match r.command {
            PUT => mutation(self.0.put(r.key, r.value)),
            DELETE => mutation(self.0.delete(r.key)),
            GET => match self.0.get(r.key) {
                Ok(Some(value)) => Reply {
                    status: Status::Success,
                    value,
                },
                Ok(None) => Reply::status(Status::NotFound),
                Err(_) => Reply::status(Status::Failure),
            },
            _ => Reply::status(Status::UnknownCommand),
        }
    }
}
fn mutation(result: Result<u64, stratum_background::Error>) -> Reply {
    use stratum_background::Error as B;
    use stratum_engine::Error as E;
    use stratum_wal::Error as W;
    Reply::status(match result {
        Ok(_) => Status::Success,
        Err(
            B::Backpressure | B::MaintenancePending | B::Stopped | B::Maintenance(_) | B::Worker(_),
        ) => Status::Rejected,
        Err(B::Engine(E::Indeterminate(_) | E::Wal(W::Indeterminate { .. }))) => {
            Status::Indeterminate
        }
        Err(B::Engine(
            E::Poisoned
            | E::Flushing
            | E::Limit(_)
            | E::Locked
            | E::Wal(W::Admission(_) | W::Encoding(_) | W::Poisoned | W::InvalidLimits | W::Locked),
        )) => Status::Rejected,
        // Unexpected recovery/corruption/I/O failures must not become success or absence.
        // Failure provides no stronger retry guarantee than uncertainty to a client.
        Err(B::Engine(
            E::Io(_)
            | E::Table(_)
            | E::Corrupt(_)
            | E::Merge(_)
            | E::Wal(W::Corruption { .. } | W::Replay { .. } | W::Io { .. }),
        )) => Status::Failure,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn precise_foreground_and_maintenance_taxonomy() {
        use stratum_background::Error as B;
        use stratum_engine::Error as E;
        use stratum_wal::Error as W;
        for error in [
            B::Backpressure,
            B::MaintenancePending,
            B::Stopped,
            B::Engine(E::Poisoned),
            B::Engine(E::Limit("test")),
            B::Engine(E::Wal(W::Poisoned)),
            B::Maintenance(E::Indeterminate(Box::new(E::Poisoned))),
        ] {
            assert_eq!(mutation(Err(error)).status, Status::Rejected);
        }
        assert_eq!(
            mutation(Err(B::Engine(E::Wal(W::Indeterminate {
                stage: stratum_wal::Stage::SyncStart,
                source: io::Error::other("injected sync failure")
            }))))
            .status,
            Status::Indeterminate
        );
        assert_eq!(
            mutation(Err(B::Engine(E::Corrupt("injected")))).status,
            Status::Failure
        );
    }
}
