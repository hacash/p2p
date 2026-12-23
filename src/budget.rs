use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub(crate) struct Budget {
    frames: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

#[derive(Debug)]
pub(crate) struct Credit {
    _frame: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

impl Budget {
    pub(crate) fn new(frames: usize, bytes: usize) -> Self {
        Self {
            frames: Arc::new(Semaphore::new(frames)),
            bytes: Arc::new(Semaphore::new(bytes)),
        }
    }

    pub(crate) async fn acquire(&self, bytes: u32) -> Credit {
        let frame = self
            .frames
            .clone()
            .acquire_owned()
            .await
            .expect("open frame budget");
        let bytes = self
            .bytes
            .clone()
            .acquire_many_owned(bytes)
            .await
            .expect("open byte budget");
        Credit {
            _frame: frame,
            _bytes: bytes,
        }
    }

    pub(crate) fn try_acquire(&self, bytes: u32) -> Option<Credit> {
        let frame = self.frames.clone().try_acquire_owned().ok()?;
        let bytes = self.bytes.clone().try_acquire_many_owned(bytes).ok()?;
        Some(Credit {
            _frame: frame,
            _bytes: bytes,
        })
    }
}
