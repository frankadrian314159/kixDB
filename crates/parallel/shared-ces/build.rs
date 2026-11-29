//! Gives the crate `KIX_BUILD`, a fingerprint of the sources that a node is built from: those of every crate here, their
//! manifests and the versions of their dependencies. Nodes of a cluster check it before they take each other's requests.
use std::fs;
use std::path::{Path, PathBuf};

/// The manifests and sources at `path`.
fn add(path: &Path, files: &mut Vec<PathBuf>) {
    match fs::read_dir(path) {
        Ok(entries) => entries.for_each(|e| add(&e.expect("a source directory").path(), files)),
        Err(_) if path.extension().is_some_and(|e| e == "rs" || e == "toml" || e == "lock") => files.push(path.into()),
        Err(_) => {}
    }
}

fn main() {
    let root = Path::new(&std::env::var("CARGO_MANIFEST_DIR").expect("set by cargo")).join("../../..");
    let crates = fs::read_dir(root.join("crates/parallel")).expect("the cluster's crates").map(|e| e.expect("a crate").path());
    let mut files = vec![];
    for source in std::iter::once(root.clone()).chain(crates).flat_map(|c| [c.join("Cargo.toml"), c.join("src")]).chain([root.join("Cargo.lock")]) {
        println!("cargo:rerun-if-changed={}", source.display());
        add(&source, &mut files);
    }
    // (by their names from the root, written one way, and without carriage returns: any checkout of the same sources
    // has the same fingerprint)
    let mut named: Vec<(String, PathBuf)> = files.into_iter().map(|f| (f.strip_prefix(&root).expect("under the root").to_string_lossy().replace('\\', "/"), f)).collect();
    named.sort();
    // FNV-1a, which is the same whatever compiles it
    let mut hash = 0xcbf29ce484222325u64;
    for (name, file) in named {
        let text = fs::read(&file).expect("a source file");
        for byte in name.bytes().chain([0]).chain(text.into_iter().filter(|&b| b != b'\r')).chain([0]) {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
    }
    println!("cargo:rustc-env=KIX_BUILD={hash:016x}");
}
