//! Reference resident lifecycle. The runtime must route all admissions through
//! this gate, persist external obligations separately and serialize lifecycle control.
use atto_fencing::authority::{self, Guard, Phase, Record};
use atto_object_store::ObjectStore;
use std::collections::BTreeSet;
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Authority(authority::Error),
    NotActive,
    Busy,
    Full,
    InvalidTicket,
    Exhausted,
    Decode,
    InvalidRecord,
}
impl From<authority::Error> for Error {
    fn from(e: authority::Error) -> Self {
        Self::Authority(e)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ticket {
    instance: u64,
    actor: String,
    epoch: u64,
    id: u64,
}
pub struct Resident<T> {
    instance: u64,
    actor: String,
    guard: Guard,
    value: Option<T>,
    draining: bool,
    sequence: u64,
    in_flight: BTreeSet<u64>,
    limit: usize,
}
impl<T> Resident<T> {
    pub fn attach(record: &Record, value: T, limit: usize) -> Result<Self, Error> {
        if record.phase != Phase::Active || limit == 0 {
            return Err(Error::InvalidRecord);
        }
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let instance = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
            .map_err(|_| Error::Exhausted)?;
        Ok(Self {
            instance,
            actor: record.actor.clone(),
            guard: record.guard(),
            value: Some(value),
            draining: false,
            sequence: 0,
            in_flight: BTreeSet::new(),
            limit,
        })
    }
    pub fn is_resident(&self) -> bool {
        self.value.is_some()
    }
    pub fn admit(&mut self) -> Result<Ticket, Error> {
        if self.draining || self.value.is_none() {
            return Err(Error::NotActive);
        }
        if self.in_flight.len() >= self.limit {
            return Err(Error::Full);
        }
        self.sequence = self.sequence.checked_add(1).ok_or(Error::Exhausted)?;
        self.in_flight.insert(self.sequence);
        Ok(Ticket {
            instance: self.instance,
            actor: self.actor.clone(),
            epoch: self.guard.epoch,
            id: self.sequence,
        })
    }
    pub fn retire(&mut self, ticket: Ticket) -> Result<(), Error> {
        if ticket.instance != self.instance
            || ticket.actor != self.actor
            || ticket.epoch != self.guard.epoch
            || !self.in_flight.remove(&ticket.id)
        {
            return Err(Error::InvalidTicket);
        }
        Ok(())
    }
    pub fn drain(&mut self) {
        self.draining = true
    }
    /// Persist state only when all admitted invocations have retired.
    /// Errors leave the resident closed to admissions; reconcile before resuming.
    pub fn sleep(
        &mut self,
        store: &mut impl ObjectStore,
        encode: impl FnOnce(&T) -> Vec<u8>,
    ) -> Result<(), Error> {
        if !self.draining || !self.in_flight.is_empty() {
            return Err(Error::Busy);
        }
        let value = self.value.as_ref().ok_or(Error::NotActive)?;
        let payload = encode(value);
        let current = authority::read(store, &self.actor)?;
        if current.guard() != self.guard || current.phase != Phase::Active {
            return Err(Error::InvalidRecord);
        }
        if current.payload != payload {
            let committed = authority::commit(store, &self.actor, &self.guard, payload)?;
            self.guard = committed.guard();
        }
        let h = authority::hibernate(store, &self.actor, &self.guard)?;
        self.guard = h.guard();
        drop(self.value.take());
        Ok(())
    }
    /// Decode before claiming a new epoch. No resident state is installed
    /// until the authoritative activation CAS succeeds.
    pub fn wake(
        &mut self,
        store: &mut impl ObjectStore,
        owner: &str,
        decode: impl FnOnce(&[u8]) -> Result<T, Error>,
    ) -> Result<(), Error> {
        if self.value.is_some() || !self.in_flight.is_empty() {
            return Err(Error::Busy);
        }
        let h = authority::read(store, &self.actor)?;
        if h.phase != Phase::Hibernated || h.guard() != self.guard {
            return Err(Error::InvalidRecord);
        }
        let value = decode(&h.payload)?;
        let active = authority::reactivate(store, &self.actor, &h.guard(), owner)?;
        self.guard = active.guard();
        self.value = Some(value);
        self.draining = false;
        self.sequence = 0;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    use std::{cell::Cell, rc::Rc};
    struct Value(Vec<u8>, Rc<Cell<u32>>);
    impl Drop for Value {
        fn drop(&mut self) {
            self.1.set(self.1.get() + 1)
        }
    }
    #[test]
    fn drain_retire_drop_and_wake() {
        let mut store = MemoryStore::default();
        let r = authority::create(&mut store, "a", "n1", vec![1]).unwrap();
        let drops = Rc::new(Cell::new(0));
        let mut resident = Resident::attach(&r, Value(vec![2], drops.clone()), 1).unwrap();
        let ticket = resident.admit().unwrap();
        assert_eq!(resident.admit(), Err(Error::Full));
        resident.drain();
        assert_eq!(resident.admit(), Err(Error::NotActive));
        assert_eq!(
            resident.sleep(&mut store, |v| v.0.clone()),
            Err(Error::Busy)
        );
        resident.retire(ticket.clone()).unwrap();
        assert_eq!(resident.retire(ticket.clone()), Err(Error::InvalidTicket));
        resident.sleep(&mut store, |v| v.0.clone()).unwrap();
        assert!(!resident.is_resident());
        assert_eq!(drops.get(), 1);
        assert_eq!(authority::read(&store, "a").unwrap().payload, vec![2]);
        assert_eq!(
            resident.wake(&mut store, "n2", |_| Err(Error::Decode)),
            Err(Error::Decode)
        );
        resident
            .wake(&mut store, "n2", |b| Ok(Value(b.to_vec(), drops.clone())))
            .unwrap();
        assert_eq!(authority::read(&store, "a").unwrap().epoch, 2);
        let fresh = resident.admit().unwrap();
        assert_eq!(resident.retire(ticket), Err(Error::InvalidTicket));
        resident.retire(fresh).unwrap();
    }
    #[test]
    fn reattachment_cannot_retire_another_residents_work() {
        let mut store = MemoryStore::default();
        let record = authority::create(&mut store, "actor", "owner", vec![]).unwrap();
        let mut first = Resident::attach(&record, (), 1).unwrap();
        let stale = first.admit().unwrap();
        let mut second = Resident::attach(&record, (), 1).unwrap();
        let active = second.admit().unwrap();
        assert_ne!(active, stale);
        second.drain();
        assert_eq!(second.retire(stale), Err(Error::InvalidTicket));
        assert_eq!(second.sleep(&mut store, |_| vec![]), Err(Error::Busy));
        second.retire(active).unwrap();
        second.sleep(&mut store, |_| vec![]).unwrap();
    }
    #[test]
    fn stale_resident_does_not_drop_state() {
        let mut store = MemoryStore::default();
        let a = authority::create(&mut store, "x", "n1", vec![1]).unwrap();
        let mut resident = Resident::attach(&a, vec![2], 1).unwrap();
        authority::transfer(&mut store, "x", &a.guard(), "n2").unwrap();
        resident.drain();
        assert_eq!(
            resident.sleep(&mut store, |v| v.clone()),
            Err(Error::InvalidRecord)
        );
        assert!(resident.is_resident());
        assert_eq!(resident.admit(), Err(Error::NotActive));
    }
}
