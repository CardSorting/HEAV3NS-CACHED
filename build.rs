// SPDX-License-Identifier: Apache-2.0

fn main() {
    if std::env::var_os("CARGO_FEATURE_CODEC").is_some() {
        println!("cargo:rerun-if-changed=native/kv_codec_cpu.cpp");
        let mut build = cc::Build::new();
        build.cpp(true).std("c++17");
        if build.get_compiler().is_like_msvc() {
            build.flag("/fp:strict").static_crt(true);
        } else {
            build
                .cpp_link_stdlib(None)
                .flag("-fno-exceptions")
                .flag("-fno-rtti")
                .flag("-fno-fast-math")
                .flag("-ffp-contract=off");
        }
        build
            .file("native/kv_codec_cpu.cpp")
            .compile("heav3ns_kv_cpu");
    }
}
