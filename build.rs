fn main() {
    const PROTOC_ENV: &str = "PROTOC";
    if std::env::var(PROTOC_ENV).is_err() {
        #[cfg(not(windows))]
        std::env::set_var(PROTOC_ENV, protobuf_src::protoc());
    }

    tonic_build::configure()
        .build_client(true)
        .build_server(false)
        .compile_protos(
            &[
                "protos/shared.proto",
                "protos/shredstream.proto",
                "protos/shreder-binary.proto",
                "protos/arpc.proto",
                "protos/jetstream.proto",
                "protos/yellowstone-deshred.proto",
            ],
            &["protos"],
        )
        .expect("compile stream protocol protobufs");

    // Omen reuses the legacy aRPC package name (`arpc`), so it is generated
    // into its own directory to keep the two `arpc.rs` files apart.
    let omen_out_dir =
        std::path::Path::new(&std::env::var("OUT_DIR").expect("OUT_DIR")).join("omen");
    std::fs::create_dir_all(&omen_out_dir).expect("create Omen protobuf output directory");
    tonic_build::configure()
        .build_client(true)
        .build_server(false)
        .out_dir(omen_out_dir)
        // The decoded payload is several times larger than every other variant.
        .boxed(".arpc.ServerMessage.payload.decoded_transaction")
        .compile_protos(&["protos/omen/arpc.proto"], &["protos/omen"])
        .expect("compile Omen protobufs");
}
