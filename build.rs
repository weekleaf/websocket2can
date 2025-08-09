fn main() {
    let mut config = prost_build::Config::new();
    config.out_dir("src");
    config
        .compile_protos(
            &["proto/msg.proto"],
            &["proto"],
        )
        .unwrap();
}