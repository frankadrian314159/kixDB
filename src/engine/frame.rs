//! The locals of a call: registers for the names that compiled code knows, which it reaches by number, and a map for
//! the others. The tree walker, and what compiled code hands back to it, reach both by name.
use crate::sym::SymId;
use crate::types::K;
use std::sync::Arc;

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
    #[inline]
    pub fn clear(&mut self) {
        self.names = None;
        self.registers.clear();
        self.others.clear();
    }
}

impl std::ops::Index<&SymId> for Frame {
    type Output = K;
    fn index(&self, name: &SymId) -> &K {
        self.get(name).expect("a local that is there")
    }
}
