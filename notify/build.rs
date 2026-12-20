//! Builds the dos.library glue of the AROS backend (`src/aros/dos_notify.c`).
//!
//! Only for an AROS target. The SDK is named by `AROS_SDK` (the `Developer`
//! directory of an AROS build, with `include/proto/dos.h`); the C compiler and
//! its flags come from cc-rs's target-suffixed environment
//! (`CC_aarch64_unknown_aros`, `CFLAGS_aarch64_unknown_aros`), which the AROS
//! cargo configuration sets.
use std::env;
use std::path::Path;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/aros/dos_notify.c");
    println!("cargo:rerun-if-env-changed=AROS_SDK");
    println!("cargo:rustc-check-cfg=cfg(target_os, values(\"aros\"))");

    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("aros") {
        return;
    }
    let sdk = env::var("AROS_SDK").expect(
        "AROS_SDK must name the AROS SDK (the Developer directory) to build notify's AROS backend",
    );
    let include = Path::new(&sdk).join("include");
    for header in ["proto/dos.h", "dos/notify.h", "dos/exall.h"] {
        assert!(
            include.join(header).is_file(),
            "{header} is missing under {}",
            include.display()
        );
    }
    cc::Build::new()
        .file("src/aros/dos_notify.c")
        .include(&include)
        .warnings(true)
        .compile("notify_aros");
}
