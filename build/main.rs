//! Writes the messages of the protocol and the calls of its REST API, from the
//! `.proto` files of the `proto` submodule, each time the crate is built.

mod calls;
mod secrets;

use std::error::Error;
use std::path::{Path, PathBuf};

use prost::Message;
use protox::Compiler;

const PACKAGE: &str = "cokuyo/v1";

fn main() -> Result<(), Box<dyn Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("proto");
    let folder = root.join(PACKAGE);
    println!("cargo::rerun-if-changed={}", folder.display());

    let mut compiler = Compiler::new([&root])?;
    compiler
        .include_source_info(true)
        .include_imports(true)
        .open_files(proto_files(&folder)?)?;
    let descriptors = compiler.file_descriptor_set();
    let pool = compiler.descriptor_pool();

    let secrets = secrets::messages(&pool);
    let mut config = prost_build::Config::new();
    config
        .enum_attribute(".cokuyo.v1", "#[non_exhaustive]")
        // Printing one by mistake would leave a password or a token in a log.
        .skip_debug(&secrets)
        // Smaller than the other kind of map, and always in the same order.
        .btree_map(["."]);
    config.compile_fds(descriptors.clone())?;
    write_json(&descriptors.encode_to_vec())?;

    let calls = calls::read(&pool)?;
    let output = PathBuf::from(std::env::var("OUT_DIR")?);
    std::fs::write(output.join("secrets.rs"), secrets::opaque(&secrets))?;
    std::fs::write(output.join("calls.rs"), calls::to_rust(&calls)?)?;
    std::fs::write(output.join("api.rs"), calls::messages(&pool, &calls)?)?;
    Ok(())
}

#[cfg(feature = "json")]
fn write_json(descriptors: &[u8]) -> Result<(), Box<dyn Error>> {
    pbjson_build::Builder::new()
        .register_descriptors(descriptors)?
        .btree_map(["."])
        .build(&[".cokuyo.v1"])?;
    Ok(())
}

#[cfg(not(feature = "json"))]
fn write_json(_: &[u8]) -> Result<(), Box<dyn Error>> {
    Ok(())
}

fn proto_files(folder: &Path) -> Result<Vec<PathBuf>, Box<dyn Error>> {
    let missing = || {
        format!(
            "there are no .proto files in {}; run `git submodule update --init`",
            folder.display()
        )
    };
    let mut files = Vec::new();
    for entry in std::fs::read_dir(folder).map_err(|_| missing())? {
        let path = entry?.path();
        if path.extension().is_some_and(|kind| kind == "proto") {
            files.push(path);
        }
    }
    if files.is_empty() {
        return Err(missing().into());
    }
    files.sort();
    Ok(files)
}
