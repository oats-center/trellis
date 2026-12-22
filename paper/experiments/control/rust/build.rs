fn main() -> Result<(), Box<dyn std::error::Error>> {
    cc::Build::new().file("writes.c").compile("write_counts");
    for name in ["send", "sendto", "sendmsg", "write", "writev"] {
        println!("cargo:rustc-link-arg=-Wl,--wrap={name}");
    }
    println!("cargo:rerun-if-changed=writes.c");
    println!("cargo:rerun-if-changed=../calls.proto");
    let mut config = prost_build::Config::new();
    config
        .protoc_executable(protoc_bin_vendored::protoc_bin_path()?)
        .default_package_filename("control");
    tonic_prost_build::configure().compile_with_config(config, &["../calls.proto"], &[".."])?;
    Ok(())
}
