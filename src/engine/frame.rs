//! The locals of calls: registers for the names that compiled code knows, which it reaches by number, and a map for
//! the others. The tree walker, and what compiled code hands back to it, reach both by name. A frame is used again by a
//! later call at the same depth, so that calls need not allocate.
use crate::sym::SymId;
use crate::types::K;
use std::sync::Arc;

/// A copy of a value: of the commonest numbers without going through the code that copies any value.
#[inline]
pub(crate) fn copy(value: &K) -> K {
    match value {
        K::Long(n) => K::Long(*n),
        K::Bool(b) => K::Bool(*b),
        K::Float(x) => K::Float(*x),
        other => other.clone(),
    }
}

/// Let go of what a register held: a number of the commonest kinds holds nothing.
#[inline(always)]
fn discard(held: Option<K>) {
    if matches!(held, None | Some(K::Long(_) | K::Bool(_) | K::Float(_))) {
        std::mem::forget(held);
    }
}

/// Write `value` into a register, letting go of what it held.
#[inline(always)]
pub(crate) fn write(register: &mut Option<K>, value: Option<K>) {
    discard(std::mem::replace(register, value));
}

#[derive(Default)]
pub(crate) struct Frame {
    /// The names of the first registers, in a call that runs compiled code.
    pub names: Option<Arc<[SymId]>>,
    /// A register for each of those names and each temporary: `None` where nothing has been put.
    pub registers: Vec<Option<K>>,
    /// The locals that have no register.
    others: foldhash::HashMap<SymId, K>,
}

impl Frame {
    #[inline]
    fn register(&self, name: SymId) -> Option<usize> {
        self.names.as_ref()?.iter().position(|&n| n == name)
    }

    #[inline]
    pub fn get(&self, name: &SymId) -> Option<&K> {
        match self.register(*name) {
            Some(at) => self.registers[at].as_ref(),
            None => self.others.get(name),
        }
    }

    #[inline]
    pub fn get_mut(&mut self, name: &SymId) -> Option<&mut K> {
        match self.register(*name) {
            Some(at) => self.registers[at].as_mut(),
            None => self.others.get_mut(name),
        }
    }

    #[inline]
    pub fn contains_key(&self, name: &SymId) -> bool {
        self.get(name).is_some()
    }

    #[inline]
    pub fn insert(&mut self, name: SymId, value: K) {
        match self.register(name) {
            Some(at) => self.registers[at] = Some(value),
            None => {
                self.others.insert(name, value);
            }
        }
    }

    /// Whether there are locals that have no register.
    pub fn has_others(&self) -> bool {
        !self.others.is_empty()
    }

    /// Empty the frame, for another call.
    fn clear(&mut self) {
        self.names = None;
        while let Some(held) = self.registers.pop() {
            discard(held);
        }
        if !self.others.is_empty() {
            self.others.clear();
        }
    }
}

impl std::ops::Index<&SymId> for Frame {
    type Output = K;
    fn index(&self, name: &SymId) -> &K {
        self.get(name).expect("a local that is there")
    }
}

/// The frames of the calls that are running, innermost last, followed by those of calls that have ended.
#[derive(Default)]
pub(crate) struct Frames {
    held: Vec<Frame>,
    running: usize,
}

impl Frames {
    #[inline]
    pub fn last(&self) -> Option<&Frame> {
        self.held[..self.running].last()
    }

    #[inline]
    pub fn last_mut(&mut self) -> Option<&mut Frame> {
        self.held[..self.running].last_mut()
    }

    pub fn is_empty(&self) -> bool {
        self.running == 0
    }

    /// An empty frame for a call that starts, and the frame of the caller, if that is a call.
    #[inline]
    pub fn enter(&mut self) -> (&mut Frame, Option<&mut Frame>) {
        if self.running == self.held.len() {
            self.held.push(Frame::default());
        }
        self.running += 1;
        let (before, from) = self.held.split_at_mut(self.running - 1);
        (&mut from[0], before.last_mut())
    }

    /// The innermost call has ended.
    pub fn leave(&mut self) {
        self.running -= 1;
        self.held[self.running].clear();
    }
}
