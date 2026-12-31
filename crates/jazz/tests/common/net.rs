//! The in-memory network the sync tests run on.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{SyncMessage, Transport, TransportError};
use jazz::records::Value;

/// One end of a connection: what it sends waits in `out`, and it receives
/// what waits in `inbound`. A test that keeps a queue can read, hold back or
/// inject messages.
///
/// It announces no wire features, unlike [`jazz::db::duplex`]: the two test
/// different protocols, so don't swap one for the other.
pub struct Pipe {
    pub out: Rc<RefCell<VecDeque<SyncMessage>>>,
    pub inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// A row's cells by column name.
pub fn cells(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(column, value)| ((*column).to_owned(), value.clone()))
        .collect()
}
