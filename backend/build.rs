fn main() {
    // On stable Rust, sqlx::migrate! tracks existing files but misses new migrations.
    println!("cargo:rerun-if-changed=migrations");
}
