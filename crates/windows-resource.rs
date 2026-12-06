use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-changed=../../img/icon.ico");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") {
        return;
    }
    let output = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo output directory"));
    let icon = output.join("PersonalWiki.ico");
    let resource = output.join("PersonalWiki.rc");
    fs::copy("../../img/icon.ico", &icon).expect("copy PersonalWiki application icon");
    let filename = icon.to_str().expect("Unicode icon path").replace('\\', "/");
    fs::write(&resource, format!("1 ICON \"{filename}\"\n")).expect("write Windows resources");
    embed_resource::compile(resource, embed_resource::NONE)
        .manifest_required()
        .expect("compile Windows resources");
}
