fn main() {
    // Debug builds keep the element tree's ids and structure, which the UI tests search
    // (i-slint-backend-testing's ElementHandle); release builds leave it out.
    let debug = std::env::var("PROFILE").as_deref() != Ok("release");
    let config = slint_build::CompilerConfiguration::new().with_debug_info(debug);
    slint_build::compile_with_config("ui/app.slint", config).expect("ui/app.slint compiles");
}
