#[test]
fn positive_control_and_steady_state() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_alloc_probe"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8(output.stdout).unwrap().lines().count(), 4);
}
