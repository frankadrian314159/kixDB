//! Relational and time-series joins matching kdb+:
//! - `ij` (inner join), `lj` (left join), `uj` (union join), `ej` (equi-join), `pj` (plus join)
//! - `aj` / `aj0` (as-of join on symbol/entity keys + monotonic time column, binary-searched per entity!)
//! - `wj` / `wj1` (window join aggregating quote windows `[lo; hi]` per trade row!)
use crate::engine::ops::{aggregate_rows, eval_unary_prim, first_rows, group_ids};
use crate::engine::par;
use crate::engine::qsql::AGGREGATES;
use crate::engine::typed;
use crate::error::{KError, KResult};
use crate::sym::{intern, resolve, SymId};
use crate::types::*;
use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use rayon::prelude::*;
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

/// Numbers for the rows of the key columns `left` and of `right` such that equal keys share one. The keys of `right` are
/// numbered first, from 0 in order of first appearance: a larger number is a key that `right` does not have.
fn key_ids(left: &[&ColVec], nleft: usize, right: &[&ColVec], nright: usize) -> (Vec<usize>, Vec<usize>) {
    // numbered as one column: values of unlike types make a general list there, and still differ
    let both: Vec<ColVec> = right.iter().zip(left).map(|(r, l)| r.concat(l)).collect();
    let mut right_ids = group_ids(&both, nright + nleft);
    let left_ids = right_ids.split_off(nright);
    (left_ids, right_ids)
}

/// The rows of `right` that have each of its keys, and for every row of `left` the number of its key's list (past the
/// last list when `right` does not have the key).
fn key_buckets(left: &[&ColVec], nleft: usize, right: &[&ColVec], nright: usize) -> (Vec<Vec<usize>>, Vec<usize>) {
    let (probe, keys) = key_ids(left, nleft, right, nright);
    let mut buckets: Vec<Vec<usize>> = Vec::new();
    for (r, id) in keys.into_iter().enumerate() {
        if id == buckets.len() {
            buckets.push(Vec::new());
        }
        buckets[id].push(r);
    }
    (buckets, probe)
}

/// How the times of two rows compare.
type Order<'a> = dyn Fn(usize, usize) -> Ordering + Sync + 'a;

/// Put each list of rows in order of time, keeping that of equal times.
fn by_time(buckets: &mut [Vec<usize>], order: &Order) {
    buckets.par_iter_mut().for_each(|rows| {
        if !rows.windows(2).all(|w| order(w[0], w[1]) != Ordering::Greater) {
            rows.sort_by(|&a, &b| order(a, b));
        }
    });
}

/// For each row of the left side, where the rows of a `` `p# `` column `r` with its key lie, if those are in order of
/// time: the index of the column then does for the lists that `key_buckets` makes.
fn parted_rows(l: &ColVec, r: &ColVec, order: &Order) -> Option<Vec<Range<usize>>> {
    if l.type_num() != r.type_num() || matches!(l, ColVec::Enum(..)) || matches!(r, ColVec::Enum(..)) || r.attr() != Attr::Parted {
        return None;
    }
    let runs = crate::index::runs(r, &l.key_bits()?)?;
    let mut seen = HashSet::new();
    let in_order = |run: &Range<usize>| run.clone().skip(1).all(|i| order(i - 1, i) != Ordering::Greater);
    runs.iter().filter(|run| !run.is_empty() && seen.insert(run.start)).all(in_order).then_some(runs)
}

/// The row of `kt` with the key of each row of `keys` (`None` where it has none): one pass over the keys of `kt`,
/// without copying them where there is one key column.
pub fn match_keys(kt: &KeyedTable, keys: &[&ColVec], nrows: usize) -> Vec<Option<usize>> {
    if let Some(found) = crate::index::key_rows(kt, keys, nrows) {
        return found;
    }
    if let ([have], [want]) = (kt.keys.vals.as_slice(), keys) {
        if have.type_num() == want.type_num() && want.len() < have.len() {
            if let (Some(wanted), Some(have)) = (want.key_bits(), have.key_bits()) {
                let mut rows: HashMap<u64, Option<usize>> = wanted.iter().map(|&k| (k, None)).collect();
                // from the end, so that the first row with a key is the one kept
                for (r, bits) in have.iter().enumerate().rev() {
                    if let Some(at) = rows.get_mut(bits) {
                        *at = Some(r);
                    }
                }
                return wanted.iter().map(|k| rows[k]).collect();
            }
        }
    }
    probe_keyed_table(kt, keys, nrows)
}

/// Probe row index in `kt` for each row of `left_key_cols` (`None` on miss).
fn probe_keyed_table(kt: &KeyedTable, left_key_cols: &[&ColVec], nrows: usize) -> Vec<Option<usize>> {
    let nright = kt.nrows();
    if nrows == 0 || nright == 0 {
        return vec![None; nrows];
    }
    if let Some(found) = crate::index::key_rows(kt, left_key_cols, nrows) {
        return found;
    }
    // The index that a key column's attribute gives spares a few probes of a large table from reading every key.
    let few = nrows.saturating_mul(4) < nright;
    if few && kt.keys.ncols() == 1 && crate::index::finds(&kt.keys.vals[0]) && kt.keys.vals[0].type_num() == left_key_cols[0].type_num() {
        let kcol = &kt.keys.vals[0];
        let lcol = left_key_cols[0];
        let klen = kcol.len();
        return (0..nrows)
            .map(|r| crate::index::find_first(kcol, &lcol.get_atom(r)).filter(|&idx| idx < klen))
            .collect();
    }
    let same_types = kt
        .keys
        .vals
        .iter()
        .zip(left_key_cols)
        .all(|(r, l)| r.plain().type_num() == l.plain().type_num());
    if same_types && nright < u32::MAX as usize {
        match (kt.keys.vals.as_slice(), left_key_cols) {
            ([rcol], [lcol]) => {
                if let (Some(rbits), Some(lbits)) = (rcol.key_bits(), lcol.key_bits()) {
                    if nrows.saturating_mul(8) < nright {
                        let mut wanted: HashMap<u64, u32> = HashMap::with_capacity(nrows);
                        for &k in lbits.iter() {
                            wanted.insert(k, u32::MAX);
                        }
                        for (r, &k) in rbits.iter().enumerate().rev() {
                            if let Some(slot) = wanted.get_mut(&k) {
                                *slot = r as u32;
                            }
                        }
                        return par::map(&lbits, |k| {
                            let v = wanted[k];
                            (v != u32::MAX).then_some(v as usize)
                        });
                    }
                    let (lo, hi) = rbits
                        .iter()
                        .fold((i64::MAX, i64::MIN), |(lo, hi), &k| (lo.min(k as i64), hi.max(k as i64)));
                    if let Some(span) = hi.checked_sub(lo).and_then(|d| usize::try_from(d).ok()).and_then(|d| d.checked_add(1)) {
                        if span <= nright.saturating_mul(5).saturating_add(256) && span <= 8_000_000 {
                            let lo = lo as u64;
                            let mut slots = vec![u32::MAX; span];
                            for (r, &k) in rbits.iter().enumerate().rev() {
                                slots[k.wrapping_sub(lo) as usize] = r as u32;
                            }
                            return par::map(&lbits, |&k| {
                                slots.get(k.wrapping_sub(lo) as usize).and_then(|&v| (v != u32::MAX).then_some(v as usize))
                            });
                        }
                    }
                    let mut map: HashMap<u64, u32> = HashMap::with_capacity(nright);
                    for (r, &k) in rbits.iter().enumerate().rev() {
                        map.insert(k, r as u32);
                    }
                    return par::map(&lbits, |k| map.get(k).map(|&v| v as usize));
                }
            }
            ([r0, r1], [l0, l1]) => {
                if let (Some(rb0), Some(rb1), Some(lb0), Some(lb1)) = (r0.key_bits(), r1.key_bits(), l0.key_bits(), l1.key_bits()) {
                    if nrows < nright {
                        let mut wanted: HashMap<(u64, u64), u32> = HashMap::with_capacity(nrows);
                        for i in 0..nrows {
                            wanted.insert((lb0[i], lb1[i]), u32::MAX);
                        }
                        for r in (0..nright).rev() {
                            if let Some(slot) = wanted.get_mut(&(rb0[r], rb1[r])) {
                                *slot = r as u32;
                            }
                        }
                        let lookup = |i: usize| {
                            let v = wanted[&(lb0[i], lb1[i])];
                            (v != u32::MAX).then_some(v as usize)
                        };
                        return match par::split(nrows) {
                            false => (0..nrows).map(lookup).collect(),
                            true => (0..nrows).into_par_iter().map(lookup).collect(),
                        };
                    }
                    let mut map: HashMap<(u64, u64), u32> = HashMap::with_capacity(nright);
                    for r in (0..nright).rev() {
                        map.insert((rb0[r], rb1[r]), r as u32);
                    }
                    let lookup = |i: usize| map.get(&(lb0[i], lb1[i])).map(|&v| v as usize);
                    return match par::split(nrows) {
                        false => (0..nrows).map(lookup).collect(),
                        true => (0..nrows).into_par_iter().map(lookup).collect(),
                    };
                }
            }
            ([r0, r1, r2], [l0, l1, l2]) => {
                if let (Some(rb0), Some(rb1), Some(rb2), Some(lb0), Some(lb1), Some(lb2)) =
                    (r0.key_bits(), r1.key_bits(), r2.key_bits(), l0.key_bits(), l1.key_bits(), l2.key_bits())
                {
                    if nrows < nright {
                        let mut wanted: HashMap<[u64; 3], u32> = HashMap::with_capacity(nrows);
                        for i in 0..nrows {
                            wanted.insert([lb0[i], lb1[i], lb2[i]], u32::MAX);
                        }
                        for r in (0..nright).rev() {
                            if let Some(slot) = wanted.get_mut(&[rb0[r], rb1[r], rb2[r]]) {
                                *slot = r as u32;
                            }
                        }
                        let lookup = |i: usize| {
                            let v = wanted[&[lb0[i], lb1[i], lb2[i]]];
                            (v != u32::MAX).then_some(v as usize)
                        };
                        return match par::split(nrows) {
                            false => (0..nrows).map(lookup).collect(),
                            true => (0..nrows).into_par_iter().map(lookup).collect(),
                        };
                    }
                    let mut map: HashMap<[u64; 3], u32> = HashMap::with_capacity(nright);
                    for r in (0..nright).rev() {
                        map.insert([rb0[r], rb1[r], rb2[r]], r as u32);
                    }
                    let lookup = |i: usize| map.get(&[lb0[i], lb1[i], lb2[i]]).map(|&v| v as usize);
                    return match par::split(nrows) {
                        false => (0..nrows).map(lookup).collect(),
                        true => (0..nrows).into_par_iter().map(lookup).collect(),
                    };
                }
            }
            _ => {}
        }
    }
    let right_key_cols: Vec<&ColVec> = kt.keys.vals.iter().collect();
    let (probe, keys) = key_ids(left_key_cols, nrows, &right_key_cols, nright);
    let first = first_rows(&keys);
    probe.into_iter().map(|id| first.get(id).copied()).collect()
}

/// Look up value rows in `kt` for each row of `probe_keys` (returns `kt.vals`-shaped `Flip` with nulls for misses).
pub fn lookup_keyed_rows(kt: &KeyedTable, probe_keys: &Flip) -> KResult<Flip> {
    if kt.keys.ncols() != probe_keys.ncols() {
        return Err(KError::length("keyed table lookup column count mismatch"));
    }
    let pcols: Vec<&ColVec> = probe_keys.vals.iter().collect();
    let gather_idx: Vec<usize> = probe_keyed_table(kt, &pcols, probe_keys.nrows())
        .into_iter()
        .map(|m| m.unwrap_or(usize::MAX))
        .collect();
    Ok(kt.vals.gather(&gather_idx))
}

/// `t1 lj kt2` — Left join of unkeyed/keyed table `lhs` with keyed table `rhs` on `rhs`'s key columns.
pub fn left_join(lhs: &K, rhs: &K) -> KResult<K> {
    let K::KeyedTable(kt) = rhs else {
        return Err(KError::ty("lj RHS must be a keyed table"));
    };
    let (left_flip, left_key_len) = match lhs {
        K::Table(t) => ((**t).clone(), None),
        K::KeyedTable(lkt) => (lkt.unkey(), Some(lkt.keys.ncols())),
        _ => return Err(KError::ty("lj LHS must be a table")),
    };

    let mut left_key_cols = Vec::with_capacity(kt.keys.ncols());
    for &kc in &kt.keys.cols {
        let idx = left_flip
            .col_idx(kc)
            .ok_or_else(|| KError::new("mismatch", format!("lj key column `{}` missing on LHS", resolve(kc))))?;
        left_key_cols.push(&left_flip.vals[idx]);
    }
    let nrows = left_flip.nrows();
    let matched = probe_keyed_table(kt, &left_key_cols, nrows);

    let mut out_cols = left_flip.cols.clone();
    let mut out_vals = left_flip.vals.clone();

    for (rc, rv) in kt.vals.cols.iter().zip(&kt.vals.vals) {
        if let Some(existing_pos) = out_cols.iter().position(|c| c == rc) {
            // kdb+ `lj` semantics: non-null RHS value overwrites LHS value; on miss (or null RHS), keep LHS!
            let merged_cv = match (&out_vals[existing_pos], rv) {
                (ColVec::Long(_, lxs), ColVec::Long(_, rxs)) => Some(ColVec::Long(
                    Attr::None,
                    Arc::new(par::map2(lxs, &matched, |&lv, &m| m.map_or(lv, |rr| if rxs[rr] == NULL_LONG { lv } else { rxs[rr] }))),
                )),
                (ColVec::Int(_, lxs), ColVec::Int(_, rxs)) => Some(ColVec::Int(
                    Attr::None,
                    Arc::new(par::map2(lxs, &matched, |&lv, &m| m.map_or(lv, |rr| if rxs[rr] == NULL_INT { lv } else { rxs[rr] }))),
                )),
                (ColVec::Float(_, lxs), ColVec::Float(_, rxs)) => Some(ColVec::Float(
                    Attr::None,
                    Arc::new(par::map2(lxs, &matched, |&lv, &m| m.map_or(lv, |rr| if rxs[rr].is_nan() { lv } else { rxs[rr] }))),
                )),
                (ColVec::Sym(_, lxs), ColVec::Sym(_, rxs)) => Some(ColVec::Sym(
                    Attr::None,
                    Arc::new(par::map2(lxs, &matched, |&lv, &m| m.map_or(lv, |rr| if rxs[rr].is_null() { lv } else { rxs[rr] }))),
                )),
                (ColVec::Bool(_, lxs), ColVec::Bool(_, rxs)) => Some(ColVec::Bool(
                    Attr::None,
                    Arc::new(crate::bools::Bools::from_fn(nrows, |r| matched[r].map_or_else(|| lxs.get(r), |rr| rxs.get(rr)))),
                )),
                _ => None,
            };
            out_vals[existing_pos] = merged_cv.unwrap_or_else(|| {
                let mut merged = Vec::with_capacity(nrows);
                for (r, m) in matched.iter().enumerate() {
                    match m {
                        Some(rr) => {
                            let rhs_v = rv.get_atom(*rr);
                            if rhs_v.is_null() {
                                merged.push(out_vals[existing_pos].get_atom(r));
                            } else {
                                merged.push(rhs_v);
                            }
                        }
                        None => merged.push(out_vals[existing_pos].get_atom(r)),
                    }
                }
                ColVec::from_atoms(merged)
            });
        } else {
            let gather_idx: Vec<usize> = par::map(&matched, |m| m.unwrap_or(usize::MAX));
            out_cols.push(*rc);
            out_vals.push(rv.gather(&gather_idx));
        }
    }

    let res_flip = Flip { cols: out_cols, vals: out_vals };
    match left_key_len {
        Some(nk) => KeyedTable::from_flip_nkeys(&res_flip, nk),
        None => Ok(K::Table(Arc::new(res_flip))),
    }
}

/// `t1 ij kt2` — Inner join of table `lhs` with keyed table `rhs`.
pub fn inner_join(lhs: &K, rhs: &K) -> KResult<K> {
    let K::KeyedTable(kt) = rhs else {
        return Err(KError::ty("ij RHS must be a keyed table"));
    };
    let (left_flip, left_key_len) = match lhs {
        K::Table(t) => ((**t).clone(), None),
        K::KeyedTable(lkt) => (lkt.unkey(), Some(lkt.keys.ncols())),
        _ => return Err(KError::ty("ij LHS must be a table")),
    };

    let mut left_key_cols = Vec::with_capacity(kt.keys.ncols());
    for &kc in &kt.keys.cols {
        let idx = left_flip
            .col_idx(kc)
            .ok_or_else(|| KError::new("mismatch", format!("ij key column `{}` missing on LHS", resolve(kc))))?;
        left_key_cols.push(&left_flip.vals[idx]);
    }
    let mut l_keep = Vec::new();
    let mut r_keep = Vec::new();
    for (r, m) in probe_keyed_table(kt, &left_key_cols, left_flip.nrows()).into_iter().enumerate() {
        if let Some(rr) = m {
            l_keep.push(r);
            r_keep.push(rr);
        }
    }

    let lf = left_flip.gather(&l_keep);
    let rf = kt.vals.gather(&r_keep);
    let mut out_cols = lf.cols;
    let mut out_vals = lf.vals;
    for (rc, rv) in rf.cols.into_iter().zip(rf.vals) {
        if let Some(pos) = out_cols.iter().position(|&c| c == rc) {
            out_vals[pos] = rv;
        } else {
            out_cols.push(rc);
            out_vals.push(rv);
        }
    }
    let res_flip = Flip { cols: out_cols, vals: out_vals };
    match left_key_len {
        Some(nk) => KeyedTable::from_flip_nkeys(&res_flip, nk),
        None => Ok(K::Table(Arc::new(res_flip))),
    }
}

/// `ej[cols; t1; t2]` — Equi-join of two tables (many-to-many hash join) on `cols`.
pub fn equi_join(cols_k: &K, lhs: &K, rhs: &K) -> KResult<K> {
    let join_cols: Vec<SymId> = match cols_k {
        K::Sym(s) => vec![*s],
        K::Vector(ColVec::Sym(_, xs)) => (**xs).clone(),
        _ => return Err(KError::ty("ej first argument must be symbol or symbol vector")),
    };
    let lf = match lhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("ej second argument must be a table")),
    };
    let rf = match rhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("ej third argument must be a table")),
    };

    let mut lk = Vec::with_capacity(join_cols.len());
    let mut rk = Vec::with_capacity(join_cols.len());
    for &c in &join_cols {
        lk.push(&lf.vals[lf.col_idx(c).ok_or_else(|| KError::value(resolve(c)))?]);
        rk.push(&rf.vals[rf.col_idx(c).ok_or_else(|| KError::value(resolve(c)))?]);
    }

    let (buckets, probe) = key_buckets(&lk, lf.nrows(), &rk, rf.nrows());
    let mut l_idx = Vec::new();
    let mut r_idx = Vec::new();
    for (r, id) in probe.into_iter().enumerate() {
        for &rr in buckets.get(id).into_iter().flatten() {
            l_idx.push(r);
            r_idx.push(rr);
        }
    }

    let lg = lf.gather(&l_idx);
    let rg = rf.gather(&r_idx);
    let mut out_cols = lg.cols;
    let mut out_vals = lg.vals;
    for (rc, rv) in rg.cols.into_iter().zip(rg.vals) {
        if join_cols.contains(&rc) {
            continue;
        }
        if let Some(pos) = out_cols.iter().position(|&c| c == rc) {
            out_vals[pos] = rv;
        } else {
            out_cols.push(rc);
            out_vals.push(rv);
        }
    }
    Ok(K::Table(Arc::new(Flip { cols: out_cols, vals: out_vals })))
}

/// `t1 pj kt2` — Plus join: adds matching numeric columns of keyed table `kt2` into `t1` (0 for missing keys).
pub fn plus_join(lhs: &K, rhs: &K) -> KResult<K> {
    let K::KeyedTable(kt) = rhs else {
        return Err(KError::ty("pj RHS must be a keyed table"));
    };
    let (left_flip, left_key_len) = match lhs {
        K::Table(t) => ((**t).clone(), None),
        K::KeyedTable(lkt) => (lkt.unkey(), Some(lkt.keys.ncols())),
        _ => return Err(KError::ty("pj LHS must be a table")),
    };

    let mut left_key_cols = Vec::with_capacity(kt.keys.ncols());
    for &kc in &kt.keys.cols {
        let idx = left_flip.col_idx(kc).ok_or_else(|| KError::value(resolve(kc)))?;
        left_key_cols.push(&left_flip.vals[idx]);
    }
    let nrows = left_flip.nrows();
    let matched = probe_keyed_table(kt, &left_key_cols, nrows);

    let mut out_cols = left_flip.cols;
    let mut out_vals = left_flip.vals;
    for (rc, rv) in kt.vals.cols.iter().zip(&kt.vals.vals) {
        if let Some(pos) = out_cols.iter().position(|c| c == rc) {
            match (&out_vals[pos], rv) {
                (ColVec::Float(_, lxs), ColVec::Float(_, rxs)) => {
                    let out = par::map2(lxs, &matched, |&lv, &m| {
                        lv + m.map_or(0.0, |rr| if rxs[rr].is_nan() { 0.0 } else { rxs[rr] })
                    });
                    out_vals[pos] = ColVec::Float(Attr::None, Arc::new(out));
                    continue;
                }
                (ColVec::Long(_, lxs), ColVec::Long(_, rxs)) => {
                    let out = par::map2(lxs, &matched, |&lv, &m| {
                        if lv == NULL_LONG {
                            NULL_LONG
                        } else {
                            lv.wrapping_add(m.map_or(0, |rr| if rxs[rr] == NULL_LONG { 0 } else { rxs[rr] }))
                        }
                    });
                    out_vals[pos] = ColVec::Long(Attr::None, Arc::new(out));
                    continue;
                }
                _ => {}
            }
        } else {
            match rv {
                ColVec::Float(_, rxs) => {
                    let out = par::map(&matched, |&m| m.map_or(0.0, |rr| if rxs[rr].is_nan() { 0.0 } else { rxs[rr] }));
                    out_cols.push(*rc);
                    out_vals.push(ColVec::Float(Attr::None, Arc::new(out)));
                    continue;
                }
                ColVec::Long(_, rxs) => {
                    let out = par::map(&matched, |&m| m.map_or(0, |rr| if rxs[rr] == NULL_LONG { 0 } else { rxs[rr] }));
                    out_cols.push(*rc);
                    out_vals.push(ColVec::Long(Attr::None, Arc::new(out)));
                    continue;
                }
                _ => {}
            }
        }
        let zero = if matches!(rv, ColVec::Float(_, _) | ColVec::Real(_, _)) { K::Float(0.0) } else { K::Long(0) };
        let addend_atoms: Vec<K> = matched
            .iter()
            .map(|m| match m {
                Some(rr) => {
                    let v = rv.get_atom(*rr);
                    if v.is_null() { zero.clone() } else { v }
                }
                None => zero.clone(),
            })
            .collect();
        let addend = K::Vector(ColVec::from_atoms(addend_atoms));
        if let Some(pos) = out_cols.iter().position(|c| c == rc) {
            if let K::Vector(summed) = crate::engine::ops::eval_binary_prim("+", &K::Vector(out_vals[pos].clone()), &addend)? {
                out_vals[pos] = summed;
            }
        } else if let K::Vector(added) = addend {
            out_cols.push(*rc);
            out_vals.push(added);
        }
    }
    let res_flip = Flip { cols: out_cols, vals: out_vals };
    match left_key_len {
        Some(nk) => KeyedTable::from_flip_nkeys(&res_flip, nk),
        None => Ok(K::Table(Arc::new(res_flip))),
    }
}

/// `t1 uj t2` — Union join of two unkeyed or keyed tables (fills missing columns with typed nulls; keyed tables upsert by key).
pub fn union_join(lhs: &K, rhs: &K) -> KResult<K> {
    match (lhs, rhs) {
        (K::Table(ta), K::Table(tb)) => {
            let mut all_cols = ta.cols.clone();
            let mut proto: Vec<ColVec> = ta.vals.iter().map(|v| v.take(0)).collect();
            for (c, v) in tb.cols.iter().zip(&tb.vals) {
                if !all_cols.contains(c) {
                    all_cols.push(*c);
                    proto.push(v.take(0));
                }
            }
            let total = ta.nrows() + tb.nrows();
            let mut out_vals = Vec::with_capacity(all_cols.len());
            for (ci, &col) in all_cols.iter().enumerate() {
                let ca = ta.col(col).cloned().unwrap_or_else(|| proto[ci].gather(&vec![usize::MAX; ta.nrows()]));
                let cb = tb.col(col).cloned().unwrap_or_else(|| proto[ci].gather(&vec![usize::MAX; tb.nrows()]));
                let merged = ca.concat(&cb);
                debug_assert_eq!(merged.len(), total);
                out_vals.push(merged);
            }
            Ok(K::Table(Arc::new(Flip { cols: all_cols, vals: out_vals })))
        }
        (K::KeyedTable(ka), K::KeyedTable(kb)) => {
            if ka.keys.cols != kb.keys.cols {
                return Err(KError::new("mismatch", "uj keyed tables must have matching key columns"));
            }
            let mut all_vcols = ka.vals.cols.clone();
            let mut proto_v: Vec<ColVec> = ka.vals.vals.iter().map(|v| v.take(0)).collect();
            for (c, v) in kb.vals.cols.iter().zip(&kb.vals.vals) {
                if !all_vcols.contains(c) {
                    all_vcols.push(*c);
                    proto_v.push(v.take(0));
                }
            }
            let (na, nb) = (ka.nrows(), kb.nrows());
            let keys: Vec<ColVec> = ka.keys.vals.iter().zip(&kb.keys.vals).map(|(a, b)| a.grow(b)).collect();
            // the number of each row's key among the rows of both tables, in order of first appearance
            let ids = group_ids(&keys, na + nb);
            let first = first_rows(&ids);
            let kvals = keys.iter().map(|k| k.gather(&first)).collect();
            let vvals = all_vcols
                .iter()
                .enumerate()
                .map(|(c, &name)| {
                    let side = |t: &KeyedTable, n| t.vals.col(name).cloned().unwrap_or_else(|| proto_v[c].gather(&vec![usize::MAX; n]));
                    let column = side(ka, na).grow(&side(kb, nb));
                    // each key takes the value of its first row, then of any later row whose value is not null
                    let mut from = first.clone();
                    for (r, &id) in ids.iter().enumerate() {
                        let has = (if r < na { &ka.vals } else { &kb.vals }).col(name).is_some();
                        if r != first[id] && has && !column.get_atom(r).is_null() {
                            from[id] = r;
                        }
                    }
                    let mixed = ka.vals.col(name).is_some_and(ColVec::is_list);
                    match column.gather(&from) {
                        // (values of one type among mixed ones make a column of that type, but a mixed column stays one)
                        ColVec::General(_, items) if !items.is_empty() && !mixed => ColVec::from_atoms((*items).clone()),
                        typed => typed,
                    }
                })
                .collect();
            Ok(K::KeyedTable(Arc::new(KeyedTable::from_flips(
                Flip { cols: ka.keys.cols.clone(), vals: kvals },
                Flip { cols: all_vcols, vals: vvals },
            ))))
        }
        _ => Err(KError::ty("uj requires two unkeyed tables or two keyed tables")),
    }
}

// ----- Time-Series As-Of Join (`aj`, `aj0`, `asof`) -------------------------

/// `aj[cols; t1; t2]` (`preserve_lhs_time = true`) and `aj0[cols; t1; t2]` (`preserve_lhs_time = false`, takes quote's time!).
///
/// The first `k - 1` symbols of `cols` are exact equality keys (typically `` `sym ``), and the last symbol of `cols`
/// is the monotonic time/timestamp column (`time`). For each row of `t1`, finds the last row of `t2` with matching
/// equality keys whose `t2.time <= t1.time` using `O(log N)` binary search per entity bucket!
pub fn asof_join(cols_k: &K, lhs: &K, rhs: &K, preserve_lhs_time: bool) -> KResult<K> {
    let cols: Vec<SymId> = match cols_k {
        K::Sym(s) => vec![*s],
        K::Vector(ColVec::Sym(_, xs)) => (**xs).clone(),
        _ => return Err(KError::ty("aj first argument must be symbol or symbol vector")),
    };
    if cols.is_empty() {
        return Err(KError::domain("aj requires at least a time column"));
    }
    let lf = match lhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("aj second argument must be a table")),
    };
    let rf = match rhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("aj third argument must be a table")),
    };

    let eq_cols = &cols[..cols.len() - 1];
    let time_col = cols[cols.len() - 1];

    let mut l_eq = Vec::with_capacity(eq_cols.len());
    let mut r_eq = Vec::with_capacity(eq_cols.len());
    for &c in eq_cols {
        l_eq.push(&lf.vals[lf.col_idx(c).ok_or_else(|| KError::value(resolve(c)))?]);
        r_eq.push(&rf.vals[rf.col_idx(c).ok_or_else(|| KError::value(resolve(c)))?]);
    }
    let l_time = &lf.vals[lf.col_idx(time_col).ok_or_else(|| KError::value(resolve(time_col)))?];
    let r_time = &rf.vals[rf.col_idx(time_col).ok_or_else(|| KError::value(resolve(time_col)))?];

    let (order, from_left) = (typed::comparer(r_time, r_time), typed::comparer(r_time, l_time));
    // the last of `len` rows, in order of time as `at` numbers them, that is not after the time of left row `r`
    fn latest(len: usize, at: impl Fn(usize) -> usize, not_after: impl Fn(usize) -> bool) -> usize {
        typed::partition(len, |m| not_after(at(m))).checked_sub(1).map_or(usize::MAX, at)
    }
    let runs = match (l_eq.as_slice(), r_eq.as_slice()) {
        (&[l], &[r]) => parted_rows(l, r, &*order),
        _ => None,
    };
    let nrows = lf.nrows();
    let from_left = &*from_left;
    let not_after = move |r: usize| move |row: usize| from_left(row, r) != Ordering::Greater;
    let matched = match runs {
        Some(runs) => par::tabulate(nrows, |r| latest(runs[r].len(), |m| runs[r].start + m, not_after(r))),
        None => {
            // the rows of each equality key, in order of time
            let (mut buckets, probe) = key_buckets(&l_eq, nrows, &r_eq, rf.nrows());
            by_time(&mut buckets, &*order);
            par::tabulate(nrows, |r| buckets.get(probe[r]).map_or(usize::MAX, |b| latest(b.len(), |m| b[m], not_after(r))))
        }
    };

    let mut out_cols = lf.cols.clone();
    let mut out_vals = lf.vals.clone();
    for (rc, rv) in rf.cols.iter().zip(&rf.vals) {
        if eq_cols.contains(rc) {
            continue;
        }
        if *rc == time_col && preserve_lhs_time {
            continue;
        }
        let gathered = rv.gather(&matched);
        if let Some(pos) = out_cols.iter().position(|c| c == rc) {
            out_vals[pos] = gathered;
        } else {
            out_cols.push(*rc);
            out_vals.push(gathered);
        }
    }

    Ok(K::Table(Arc::new(Flip { cols: out_cols, vals: out_vals })))
}

pub fn asof_op(lhs: &K, rhs: &K) -> KResult<K> {
    if !matches!(lhs, K::Table(_) | K::KeyedTable(_)) {
        return Err(KError::ty("asof LHS must be a table"));
    }
    let cols = match rhs {
        K::Dict(d) => {
            let K::Vector(ColVec::Sym(_, cs)) = &*d.keys else {
                return Err(KError::ty("asof RHS dictionary must have symbol keys"));
            };
            let probe_t = crate::engine::ops::enlist_op(rhs);
            let joined = asof_join(&K::Vector(ColVec::Sym(Attr::None, cs.clone())), &probe_t, lhs, true)?;
            return Ok(crate::engine::ops::first_op(&without(joined, cs)?));
        }
        K::Table(rt) => rt.cols.clone(),
        _ => return Err(KError::ty("asof RHS must be dict or table")),
    };
    without(asof_join(&K::Vector(ColVec::Sym(Attr::None, Arc::new(cols.clone()))), rhs, lhs, true)?, &cols)
}

/// A table without the columns `names`: `asof` gives only what it looked up.
fn without(table: K, names: &[SymId]) -> KResult<K> {
    match table {
        K::Table(t) => {
            let (cols, vals) = t.cols.iter().zip(&t.vals).filter(|(c, _)| !names.contains(c)).map(|(c, v)| (*c, v.clone())).unzip();
            Ok(K::Table(Arc::new(Flip { cols, vals })))
        }
        other => Ok(other),
    }
}

// ----- Window Join (`wj`, `wj1`) --------------------------------------------

/// `wj[w; cols; t; (q; (agg1; `col1); (agg2; `col2); ...)]`
/// `w` is a 2-element list `(lo_times; hi_times)` parallel to `t`'s rows.
/// `wj` (`prevailing = true`) includes the prevailing quote at or just before `lo` in each window;
/// `wj1` (`prevailing = false`) considers strictly quotes inside `[lo, hi]`.
pub fn window_join(
    w_k: &K,
    cols_k: &K,
    lhs: &K,
    spec_k: &K,
    prevailing: bool,
    mut apply_fn: impl FnMut(&Func, &[K]) -> KResult<K>,
) -> KResult<K> {
    let K::Vector(w_pair) = w_k else {
        return Err(KError::ty("wj first argument must be a 2-element window list (lo; hi)"));
    };
    if w_pair.len() != 2 {
        return Err(KError::length("wj window list must have 2 elements (lo; hi)"));
    }
    let (K::Vector(lo_vec), K::Vector(hi_vec)) = (w_pair.get_atom(0), w_pair.get_atom(1)) else {
        return Err(KError::ty("wj window bounds must be vectors"));
    };

    let cols: Vec<SymId> = match cols_k {
        K::Sym(s) => vec![*s],
        K::Vector(ColVec::Sym(_, xs)) => (**xs).clone(),
        _ => return Err(KError::ty("wj second argument must be symbol or symbol vector")),
    };
    if cols.is_empty() {
        return Err(KError::domain("wj requires at least a time column"));
    }
    let lf = match lhs {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("wj third argument must be a table")),
    };
    if lo_vec.len() != lf.nrows() || hi_vec.len() != lf.nrows() {
        return Err(KError::length("wj window vectors must match LHS row count"));
    }

    let K::Vector(spec_list) = spec_k else {
        return Err(KError::ty("wj fourth argument must be (quote_table; (agg; `col); ...)"));
    };
    if spec_list.is_empty() {
        return Err(KError::length("wj spec cannot be empty"));
    }
    let q_val = spec_list.get_atom(0);
    let rf = match &q_val {
        K::Table(t) => (**t).clone(),
        K::KeyedTable(kt) => kt.unkey(),
        _ => return Err(KError::ty("wj spec[0] must be a quote table")),
    };

    let mut aggs: Vec<(Func, SymId, usize)> = Vec::new();
    for i in 1..spec_list.len() {
        let item = spec_list.get_atom(i);
        let K::Vector(pair) = item else {
            return Err(KError::ty("wj agg spec must be (func; `col)"));
        };
        if pair.len() != 2 {
            return Err(KError::length("wj agg spec must have 2 elements (func; `col)"));
        }
        let func = match pair.get_atom(0) {
            K::Func(func) => Some(func),
            // `::` keeps the values of the window
            K::Null => Some(Func::Prim(intern("::"))),
            _ => None,
        };
        let Some(func) = func else {
            return Err(KError::ty("wj agg spec[0] must be a function"));
        };
        let K::Sym(col_sym) = pair.get_atom(1) else {
            return Err(KError::ty("wj agg spec[1] must be a column symbol"));
        };
        let ci = rf.col_idx(col_sym).ok_or_else(|| KError::value(resolve(col_sym)))?;
        aggs.push((func, col_sym, ci));
    }

    let eq_cols = &cols[..cols.len() - 1];
    let time_col = cols[cols.len() - 1];
    let mut l_eq = Vec::with_capacity(eq_cols.len());
    let mut r_eq = Vec::with_capacity(eq_cols.len());
    for &c in eq_cols {
        l_eq.push(&lf.vals[lf.col_idx(c).ok_or_else(|| KError::value(resolve(c)))?]);
        r_eq.push(&rf.vals[rf.col_idx(c).ok_or_else(|| KError::value(resolve(c)))?]);
    }
    let r_time = &rf.vals[rf.col_idx(time_col).ok_or_else(|| KError::value(resolve(time_col)))?];

    let nrows = lf.nrows();
    let order = typed::comparer(r_time, r_time);
    // as in `aj`, the rows of each key of parted quotes are found where they lie; else they are listed and put in order
    let runs = match (l_eq.as_slice(), r_eq.as_slice()) {
        (&[l], &[r]) => parted_rows(l, r, &*order),
        _ => None,
    };
    let numbers: Vec<usize> = (0..if runs.is_some() { rf.nrows() } else { 0 }).collect();
    let listed = runs.is_none().then(|| {
        let (mut buckets, probe) = key_buckets(&l_eq, nrows, &r_eq, rf.nrows());
        by_time(&mut buckets, &*order);
        (buckets, probe)
    });
    let (from_lo, from_hi) = (typed::comparer(r_time, &lo_vec), typed::comparer(r_time, &hi_vec));

    // the quotes of each row's window
    let windows: Vec<&[usize]> = par::tabulate(nrows, |r| {
        // the quotes of the row's key, in order of time
        let b: &[usize] = match (&runs, &listed) {
            (Some(runs), _) => &numbers[runs[r].clone()],
            (None, Some((buckets, probe))) => buckets.get(probe[r]).map_or(&[], Vec::as_slice),
            (None, None) => &[],
        };
        // the first quote at or after `lo`, and the first after `hi`
        let first = typed::partition(b.len(), |m| from_lo(b[m], r) == Ordering::Less);
        let end = typed::partition(b.len(), |m| from_hi(b[m], r) != Ordering::Greater);
        // (`wj` takes the quote before `lo` too, if none is right at `lo`)
        let at_lo = first < b.len() && from_lo(b[first], r) == Ordering::Equal;
        let start = if prevailing && !at_lo { first.saturating_sub(1) } else { first };
        if start < end {
            &b[start..end]
        } else if prevailing && first > 0 && end == first {
            &b[first - 1..first]
        } else {
            &[]
        }
    });

    // built-in aggregates are applied to the windows on all threads, other functions row by row
    let verb = |func: &Func| match func {
        Func::Prim(name) => Some(resolve(*name)).filter(|name| AGGREGATES.contains(name)),
        _ => None,
    };
    let agg_results: Vec<Vec<K>> = if aggs.iter().all(|(func, ..)| verb(func).is_some()) {
        let column = |(func, _, ci): &(Func, SymId, usize)| {
            let (verb, values) = (verb(func).unwrap(), &rf.vals[*ci]);
            let one = |r: usize| match windows[r] {
                [] => eval_unary_prim(verb, &K::Vector(values.gather(&[]))),
                rows => aggregate_rows(verb, values, rows),
            };
            par::tabulate(nrows, one).into_iter().collect::<KResult<Vec<K>>>()
        };
        aggs.iter().map(column).collect::<KResult<_>>()?
    } else {
        let mut results: Vec<Vec<K>> = vec![Vec::with_capacity(nrows); aggs.len()];
        for rows in &windows {
            for ((func, _, ci), column) in aggs.iter().zip(&mut results) {
                column.push(apply_fn(func, &[K::Vector(rf.vals[*ci].gather(rows))])?);
            }
        }
        results
    };

    let mut out_cols = lf.cols;
    let mut out_vals = lf.vals;
    let mut name_counts: HashMap<SymId, usize> = HashMap::new();
    for ((_func, csym, _ci), col_atoms) in aggs.into_iter().zip(agg_results) {
        let cnt = name_counts.entry(csym).or_insert(0);
        let final_name = if *cnt == 0 && !out_cols.contains(&csym) {
            csym
        } else {
            crate::sym::intern(&format!("{}{}", resolve(csym), *cnt))
        };
        *cnt += 1;
        out_cols.push(final_name);
        out_vals.push(ColVec::from_atoms(col_atoms));
    }

    Ok(K::Table(Arc::new(Flip { cols: out_cols, vals: out_vals })))
}
